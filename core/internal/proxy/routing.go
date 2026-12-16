package proxy

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/alpkeskin/rota/core/internal/models"
	"github.com/alpkeskin/rota/core/pkg/logger"
)

const (
	defaultUpstreamTimeout = 90 * time.Second
	minConnectTimeout      = 30 * time.Second
)

// routeCandidate is a selected upstream proxy plus the routing facts the
// unified engine needs: manual mode is terminal (no retry, no fallback, no
// eviction), scope is the pool id used for CONNECT force-disconnect, and
// selectorIdx identifies the source selector for eviction updates.
type routeCandidate struct {
	proxy       *models.Proxy
	manual      bool
	scope       int
	selectorIdx int
}

// routeSource supplies candidates in policy order. Pool chains and global
// rotation both satisfy it; the unified engine owns retry, fallback and
// transport/dial behaviour for both.
type routeSource interface {
	next(ctx context.Context, tried map[int]bool) (routeCandidate, error)
	onFailure(candidate routeCandidate)
	onSuccess(candidate routeCandidate)
	onTunnelConnected(candidate routeCandidate, conn net.Conn)
}

type routingPolicy struct {
	maxAttempts     int
	perProxyRetries int
	timeout         time.Duration
	followRedirect  bool
}

func newRoutingPolicy(settings *models.RotationSettings, maxAttempts int) routingPolicy {
	if maxAttempts <= 0 {
		maxAttempts = 5
	}
	perProxyRetries := 1
	if settings != nil && settings.Retries > 0 {
		perProxyRetries = settings.Retries
	}
	followRedirect := true
	if settings != nil {
		followRedirect = settings.FollowRedirect
	}
	return routingPolicy{
		maxAttempts:     maxAttempts,
		perProxyRetries: perProxyRetries,
		timeout:         upstreamTimeout(settings),
		followRedirect:  followRedirect,
	}
}

func upstreamTimeout(settings *models.RotationSettings) time.Duration {
	if settings != nil && settings.Timeout > 0 {
		return time.Duration(settings.Timeout) * time.Second
	}
	return defaultUpstreamTimeout
}

func globalRoutingPolicy(settings *models.RotationSettings) routingPolicy {
	maxAttempts := 1
	if settings != nil && settings.Fallback && settings.FallbackMaxRetries > 0 {
		maxAttempts = settings.FallbackMaxRetries
	}
	return newRoutingPolicy(settings, maxAttempts)
}

func poolRoutingPolicy(settings *models.RotationSettings, maxAttempts int) routingPolicy {
	policy := newRoutingPolicy(settings, maxAttempts)
	// Pool chains pick a fresh proxy for every attempt; per-proxy retries
	// stay at one so the user's max_retries remains the total chain budget.
	policy.perProxyRetries = 1
	return policy
}

func isTerminalRoutingError(err error) bool {
	return errors.Is(err, ErrManualNoActiveProxy) || errors.Is(err, ErrManualProxyUnavailable)
}

// upstreamRouter is the single implementation of proxy selection retry,
// fallback, transport choice and CONNECT dialing. Sources only decide which
// candidate comes next and what to do when it fails or succeeds.
type upstreamRouter struct {
	source   routeSource
	policy   routingPolicy
	logger   *logger.Logger
	recorder *OutcomeRecorder
}

func newUpstreamRouter(source routeSource, policy routingPolicy, log *logger.Logger, recorder *OutcomeRecorder) *upstreamRouter {
	return &upstreamRouter{source: source, policy: policy, logger: log, recorder: recorder}
}

// SendHTTP forwards req through the source's candidates. Each selected
// proxy attempt is reported to the recorder.
func (r *upstreamRouter) SendHTTP(req *http.Request, ctx context.Context) (*http.Response, *models.Proxy, error) {
	tried := make(map[int]bool)
	var lastErr error

	for attempt := 0; attempt < r.policy.maxAttempts; attempt++ {
		candidate, err := r.source.next(ctx, tried)
		if err != nil {
			if isTerminalRoutingError(err) {
				return nil, nil, err
			}
			if lastErr != nil {
				return nil, nil, fmt.Errorf("all %d attempts failed, last: %w", r.policy.maxAttempts, lastErr)
			}
			return nil, nil, fmt.Errorf("no proxy available: %w", err)
		}
		if tried[candidate.proxy.ID] {
			continue
		}
		tried[candidate.proxy.ID] = true

		if r.logger != nil {
			r.logger.Debug("upstream router: trying proxy",
				"attempt", attempt+1,
				"max", r.policy.maxAttempts,
				"proxy", candidate.proxy.Address,
				"manual", candidate.manual,
			)
		}

		attemptStart := time.Now()
		resp, err := r.tryHTTP(req, ctx, candidate.proxy)
		elapsed := time.Since(attemptStart)
		if err != nil {
			if r.recorder != nil {
				r.recorder.HTTPAttempt(candidate.proxy, req, nil, err, elapsed, attemptStart)
			}
			if candidate.manual {
				return nil, candidate.proxy, fmt.Errorf("manual proxy %s failed: %w", candidate.proxy.Address, err)
			}
			if !errors.Is(err, errTransportBuild) {
				r.source.onFailure(candidate)
			}
			lastErr = fmt.Errorf("proxy %s attempt %d: %w", candidate.proxy.Address, attempt+1, err)
			if r.logger != nil {
				r.logger.Warn("upstream router: proxy failed", "proxy", candidate.proxy.Address, "error", err)
			}
			continue
		}

		r.source.onSuccess(candidate)
		if r.recorder != nil {
			r.recorder.HTTPAttempt(candidate.proxy, req, resp, nil, elapsed, attemptStart)
		}
		if r.logger != nil {
			r.logger.Debug("upstream router: success",
				"proxy", candidate.proxy.Address,
				"status", resp.StatusCode,
			)
		}
		return resp, candidate.proxy, nil
	}

	if lastErr == nil {
		lastErr = errors.New("no untried proxies available")
	}
	return nil, nil, fmt.Errorf("all %d attempts failed, last: %w", r.policy.maxAttempts, lastErr)
}

// Connect opens a CONNECT tunnel through the source's candidates. Failed
// establishment attempts are recorded; the tunnel lifecycle is recorded by
// the caller once the tunnel closes.
func (r *upstreamRouter) Connect(host string, ctx context.Context) (net.Conn, *models.Proxy, int, error) {
	tried := make(map[int]bool)
	var lastErr error
	timeout := r.policy.timeout
	if timeout < minConnectTimeout {
		timeout = minConnectTimeout
	}

	for attempt := 0; attempt < r.policy.maxAttempts; attempt++ {
		candidate, err := r.source.next(ctx, tried)
		if err != nil {
			if isTerminalRoutingError(err) {
				return nil, nil, 0, err
			}
			if lastErr != nil {
				return nil, nil, 0, fmt.Errorf("all %d attempts failed, last: %w", r.policy.maxAttempts, lastErr)
			}
			return nil, nil, 0, fmt.Errorf("no proxy available: %w", err)
		}
		if tried[candidate.proxy.ID] {
			continue
		}
		tried[candidate.proxy.ID] = true

		if r.logger != nil {
			r.logger.Debug("upstream router CONNECT: trying proxy",
				"attempt", attempt+1,
				"proxy", candidate.proxy.Address,
				"host", host,
				"manual", candidate.manual,
			)
		}

		attemptStart := time.Now()
		conn, err := r.tryConnect(candidate.proxy, host, timeout)
		elapsed := time.Since(attemptStart)
		if err != nil {
			if r.recorder != nil {
				r.recorder.TunnelAttempt(candidate.proxy, host, err, elapsed, attemptStart)
			}
			if candidate.manual {
				return nil, candidate.proxy, 0, fmt.Errorf("manual proxy %s CONNECT failed: %w", candidate.proxy.Address, err)
			}
			r.source.onFailure(candidate)
			lastErr = fmt.Errorf("CONNECT proxy %s attempt %d: %w", candidate.proxy.Address, attempt+1, err)
			if r.logger != nil {
				r.logger.Warn("upstream router CONNECT: failed", "proxy", candidate.proxy.Address, "error", err)
			}
			continue
		}

		r.source.onTunnelConnected(candidate, conn)
		r.source.onSuccess(candidate)
		if r.logger != nil {
			r.logger.Debug("upstream router CONNECT: success", "proxy", candidate.proxy.Address, "host", host)
		}
		return conn, candidate.proxy, candidate.scope, nil
	}

	if lastErr == nil {
		lastErr = errors.New("no untried proxies available")
	}
	return nil, nil, 0, fmt.Errorf("all %d CONNECT attempts failed, last: %w", r.policy.maxAttempts, lastErr)
}

var errTransportBuild = errors.New("transport build failed")

func (r *upstreamRouter) tryHTTP(req *http.Request, ctx context.Context, proxy *models.Proxy) (*http.Response, error) {
	var lastErr error
	for retry := 0; retry < r.policy.perProxyRetries; retry++ {
		transport, err := GetOrCreateTransport(proxy)
		if err != nil {
			// Transport-build failure is a local/config error, not a proxy
			// fault — do not count it toward eviction (AUD-11).
			return nil, fmt.Errorf("%w for %s: %v", errTransportBuild, proxy.Address, err)
		}

		client := &http.Client{
			Transport: transport,
			Timeout:   r.policy.timeout,
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				if !r.policy.followRedirect {
					return http.ErrUseLastResponse
				}
				if len(via) >= 10 {
					return fmt.Errorf("stopped after 10 redirects")
				}
				return nil
			},
		}

		cloned := req.Clone(ctx)
		cloned.RequestURI = ""
		resp, err := client.Do(cloned)
		if err != nil {
			// On a redirect-limit (or similar) error, client.Do can return a
			// non-nil response whose body must still be closed (AUD-28).
			if resp != nil {
				resp.Body.Close() //nolint:errcheck
			}
			lastErr = fmt.Errorf("proxy %s failed: %w", proxy.Address, err)
			if retry < r.policy.perProxyRetries-1 {
				continue
			}
			return nil, lastErr
		}
		return resp, nil
	}
	return nil, lastErr
}

func (r *upstreamRouter) tryConnect(proxy *models.Proxy, host string, timeout time.Duration) (net.Conn, error) {
	var lastErr error
	for retry := 0; retry < r.policy.perProxyRetries; retry++ {
		conn, err := dialUpstream(proxy, host, timeout)
		if err != nil {
			lastErr = err
			if retry < r.policy.perProxyRetries-1 {
				continue
			}
			return nil, lastErr
		}
		return conn, nil
	}
	return nil, lastErr
}

// globalRouteSource adapts the global ProxySelector to routeSource.
type globalRouteSource struct {
	selector ProxySelector
}

func (g *globalRouteSource) next(ctx context.Context, _ map[int]bool) (routeCandidate, error) {
	p, err := g.selector.Select(ctx)
	if err != nil {
		return routeCandidate{}, err
	}
	return routeCandidate{proxy: p}, nil
}

func (g *globalRouteSource) onFailure(routeCandidate)                   {}
func (g *globalRouteSource) onSuccess(routeCandidate)                   {}
func (g *globalRouteSource) onTunnelConnected(routeCandidate, net.Conn) {}
