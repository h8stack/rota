package proxy

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/alpkeskin/rota/core/internal/database"
	"github.com/alpkeskin/rota/core/internal/models"
	"github.com/alpkeskin/rota/core/pkg/logger"
	"h12.io/socks"
)

// chainFailureThreshold is the number of consecutive failures a proxy must
// accumulate within a chain before it is evicted from its pool (AUD-11).
const chainFailureThreshold = 3

// PoolChain holds an ordered list of pool selectors for a user:
// index 0 = main pool, index 1..N = fallback pools.
// It refreshes pool selectors periodically and provides the high-level
// SendWithRetry / ConnectWithRetry methods used by the proxy handler.
type PoolChain struct {
	selectors []*PoolSelector
	logger    *logger.Logger
	maxRetry  int // total upstream attempts across all pools

	// failCounts tracks consecutive failures per proxy id so a single transient
	// error doesn't evict an otherwise-healthy proxy (AUD-11).
	mu         sync.Mutex
	failCounts map[int]int

	// registry (optional) tracks CONNECT tunnels per pool from the
	// moment the upstream dial succeeds, so a manual force-disconnect
	// also catches tunnels still being established. The handler adds
	// the client conn as a peer after hijack.
	registry *ConnectionRegistry
}

// SetConnectionRegistry attaches the shared connection registry.
func (c *PoolChain) SetConnectionRegistry(r *ConnectionRegistry) {
	c.registry = r
}

// NewPoolChain builds a PoolChain from an ordered list of ProxyPool objects.
func NewPoolChain(db *database.DB, pools []models.ProxyPool, maxRetry int, log *logger.Logger) *PoolChain {
	selectors := make([]*PoolSelector, 0, len(pools))
	for _, p := range pools {
		selectors = append(selectors, NewPoolSelector(db, p))
	}
	return &PoolChain{
		selectors:  selectors,
		logger:     log,
		maxRetry:   maxRetry,
		failCounts: make(map[int]int),
	}
}

// HasSelectors reports whether the chain has at least one pool. A user
// with no main/fallback pools resolves to an empty chain; the handler
// treats that as "no pool configured" and uses global rotation (the
// behaviour the Users page promises) instead of failing every request.
func (c *PoolChain) HasSelectors() bool {
	return c != nil && len(c.selectors) > 0
}

// RefreshPool reloads only the selector(s) for poolID (used to push a
// manual-routing switch into live per-user chains immediately instead
// of waiting for the periodic refresh). Returns true if a matching
// selector was refreshed.
func (c *PoolChain) RefreshPool(ctx context.Context, poolID int) bool {
	refreshed := false
	for _, sel := range c.selectors {
		if sel.poolID != poolID {
			continue
		}
		if err := sel.Refresh(ctx); err != nil {
			c.logger.Warn("pool selector refresh after manual switch failed", "pool_id", poolID, "error", err)
			continue
		}
		refreshed = true
	}
	return refreshed
}

// Refresh reloads all pool selectors (non-blocking goroutine).
func (c *PoolChain) Refresh(ctx context.Context) {
	var wg sync.WaitGroup
	for _, sel := range c.selectors {
		sel := sel
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := sel.Refresh(ctx); err != nil {
				c.logger.Warn("pool selector refresh failed", "pool_id", sel.poolID, "error", err)
			}
		}()
	}
	wg.Wait()
}

// pickProxy iterates through pool selectors until it finds an active proxy
// that hasn't been tried yet. Returns (proxy, selectorIndex, fromManualPool).
// The manual flag is captured atomically with the selection (see
// PoolSelector.selectWithManualFlag), never re-checked afterwards.
//
// A manual pool is terminal for the chain: its pinned proxy is the only
// candidate, and if it is unavailable the error is returned immediately
// instead of falling through to later pools — manual mode must never
// silently switch upstreams.
func (c *PoolChain) pickProxy(ctx context.Context, tried map[int]bool) (*models.Proxy, int, bool, error) {
	for i, sel := range c.selectors {
		if sel.IsManual() {
			p, fromManual, err := sel.selectWithManualFlag(ctx)
			if err != nil {
				return nil, i, false, err
			}
			if tried[p.ID] {
				return nil, i, false, fmt.Errorf("pool %d: pinned proxy %d already attempted: %w", sel.poolID, p.ID, ErrManualProxyUnavailable)
			}
			return p, i, fromManual, nil
		}
		if !sel.HasActive() {
			continue
		}
		// Try up to len(proxies) times to find an untried one in this pool.
		// selectWithManualFlag keeps the manual flag atomic with the
		// pick even if the pool flips mode mid-loop.
		for attempt := 0; attempt < 10; attempt++ {
			p, fromManual, err := sel.selectWithManualFlag(ctx)
			if err != nil {
				break
			}
			if !tried[p.ID] {
				return p, i, fromManual, nil
			}
		}
	}
	return nil, -1, false, fmt.Errorf("no untried proxies available across all pools")
}

// markFailed records a failure for the proxy and only removes it from its pool's
// in-memory list after chainFailureThreshold consecutive failures, so transient
// timeouts don't immediately evict a healthy proxy (AUD-11).
func (c *PoolChain) markFailed(selIdx int, proxyID int) {
	c.mu.Lock()
	c.failCounts[proxyID]++
	count := c.failCounts[proxyID]
	if count >= chainFailureThreshold {
		delete(c.failCounts, proxyID)
	}
	c.mu.Unlock()

	if count < chainFailureThreshold {
		return
	}
	if selIdx >= 0 && selIdx < len(c.selectors) {
		c.selectors[selIdx].RemoveProxy(proxyID)
	}
}

// markSucceeded resets the consecutive-failure counter for a proxy.
func (c *PoolChain) markSucceeded(proxyID int) {
	c.mu.Lock()
	delete(c.failCounts, proxyID)
	c.mu.Unlock()
}

// SendWithRetry attempts to forward an HTTP request through the chain.
// On each attempt it picks the next fresh proxy. If a pool has no active proxies
// it moves to the next pool automatically.
func (c *PoolChain) SendWithRetry(
	req *http.Request,
	ctx context.Context,
	rotationSettings *models.RotationSettings,
	log *logger.Logger,
) (*http.Response, int, error) {
	tried := make(map[int]bool)
	maxAttempts := c.maxRetry
	if maxAttempts <= 0 {
		maxAttempts = 5
	}

	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		selectedProxy, selIdx, manual, err := c.pickProxy(ctx, tried)
		if err != nil {
			if errors.Is(err, ErrManualNoActiveProxy) || errors.Is(err, ErrManualProxyUnavailable) {
				return nil, 0, err
			}
			return nil, 0, fmt.Errorf("no proxy available: %w", lastErr)
		}
		tried[selectedProxy.ID] = true

		log.Info("pool chain: trying proxy",
			"attempt", attempt+1,
			"max", maxAttempts,
			"pool_idx", selIdx,
			"proxy", selectedProxy.Address,
		)

		transport, err := CreateProxyTransport(selectedProxy)
		if err != nil {
			// Transport-build failure is a local/config error, not a proxy fault —
			// do not count it toward eviction (AUD-11).
			if manual {
				return nil, selectedProxy.ID, fmt.Errorf("manual proxy %s: failed to create transport: %w", selectedProxy.Address, err)
			}
			lastErr = err
			continue
		}

		timeout := 90
		if rotationSettings != nil && rotationSettings.Timeout > 0 {
			timeout = rotationSettings.Timeout
		}

		client := &http.Client{
			Transport: transport,
			Timeout:   time.Duration(timeout) * time.Second,
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				if rotationSettings != nil && !rotationSettings.FollowRedirect {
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
			// On a redirect-limit (or similar) error client.Do can return a non-nil
			// response whose body must still be closed to avoid leaking it (AUD-28).
			if resp != nil {
				resp.Body.Close()
			}
			if manual {
				// Genuinely manual: no retry on another proxy, no
				// fallback pool, no eviction — surface the failure.
				return nil, selectedProxy.ID, fmt.Errorf("manual proxy %s failed: %w", selectedProxy.Address, err)
			}
			lastErr = fmt.Errorf("proxy %s attempt %d: %w", selectedProxy.Address, attempt+1, err)
			log.Warn("pool chain: proxy failed", "proxy", selectedProxy.Address, "err", err)
			c.markFailed(selIdx, selectedProxy.ID)
			continue
		}

		c.markSucceeded(selectedProxy.ID)
		log.Info("pool chain: success",
			"proxy", selectedProxy.Address,
			"status", resp.StatusCode,
		)
		return resp, selectedProxy.ID, nil
	}

	return nil, 0, fmt.Errorf("all %d attempts failed, last: %w", maxAttempts, lastErr)
}

// ConnectWithRetry establishes a TCP tunnel (HTTPS CONNECT) through the chain.
// It returns the tunnel conn, the proxy that supplied it, and that
// proxy's pool id (the routing scope used for force-disconnect).
func (c *PoolChain) ConnectWithRetry(
	host string,
	ctx context.Context,
	rotationSettings *models.RotationSettings,
	log *logger.Logger,
) (net.Conn, int, int, error) {
	tried := make(map[int]bool)
	maxAttempts := c.maxRetry
	if maxAttempts <= 0 {
		maxAttempts = 5
	}

	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		selectedProxy, selIdx, manual, err := c.pickProxy(ctx, tried)
		if err != nil {
			if errors.Is(err, ErrManualNoActiveProxy) || errors.Is(err, ErrManualProxyUnavailable) {
				return nil, 0, 0, err
			}
			return nil, 0, 0, fmt.Errorf("no proxy available: %w", lastErr)
		}
		tried[selectedProxy.ID] = true

		log.Info("pool chain CONNECT: trying proxy",
			"attempt", attempt+1,
			"proxy", selectedProxy.Address,
			"host", host,
		)

		// Reuse the existing connectViaProxy logic via a temporary handler
		conn, err := connectViaProxyStandalone(selectedProxy, host, rotationSettings)
		if err != nil {
			if manual {
				return nil, selectedProxy.ID, 0, fmt.Errorf("manual proxy %s CONNECT failed: %w", selectedProxy.Address, err)
			}
			lastErr = fmt.Errorf("CONNECT proxy %s attempt %d: %w", selectedProxy.Address, attempt+1, err)
			log.Warn("pool chain CONNECT: failed", "proxy", selectedProxy.Address, "err", err)
			c.markFailed(selIdx, selectedProxy.ID)
			continue
		}

		poolID := 0
		if selIdx >= 0 && selIdx < len(c.selectors) {
			poolID = c.selectors[selIdx].poolID
		}
		// Register at dial success so force-disconnect also catches
		// tunnels still being established (handler adds the client
		// conn as a peer after hijack; it also unregisters on return,
		// which covers this entry).
		if c.registry != nil {
			c.registry.Register(poolID, selectedProxy.ID, conn)
		}
		c.markSucceeded(selectedProxy.ID)
		log.Info("pool chain CONNECT: success", "proxy", selectedProxy.Address, "host", host)
		return conn, selectedProxy.ID, poolID, nil
	}

	return nil, 0, 0, fmt.Errorf("all %d CONNECT attempts failed, last: %w", maxAttempts, lastErr)
}

// connectViaProxyStandalone is a standalone version of connectViaProxy (no handler receiver needed).
func connectViaProxyStandalone(p *models.Proxy, host string, settings *models.RotationSettings) (net.Conn, error) {
	timeout := 90 * time.Second
	if settings != nil && settings.Timeout > 0 {
		timeout = time.Duration(settings.Timeout) * time.Second
	}
	if timeout < 30*time.Second {
		timeout = 30 * time.Second
	}

	switch p.Protocol {
	case "socks5":
		return connectViaSocks5(p, host)
	case "socks4", "socks4a":
		return connectViaSocks4Standalone(p, host)
	case "http", "https":
		return connectViaHTTPStandalone(p, host, timeout)
	default:
		return nil, fmt.Errorf("unsupported protocol for CONNECT: %s", p.Protocol)
	}
}

// connectViaSocks4Standalone dials host through a SOCKS4/SOCKS4A proxy using the
// h12.io/socks package (the same dialer the HTTP transport path uses). Routing
// socks4 through the x/net SOCKS5 dialer speaks the wrong protocol (AUD-2).
func connectViaSocks4Standalone(p *models.Proxy, host string) (net.Conn, error) {
	// URI format understood by socks.Dial: socks4://[user@]host:port
	proxyURL := p.Protocol + "://" + p.Address
	if p.Username != nil && *p.Username != "" {
		proxyURL = fmt.Sprintf("%s://%s@%s", p.Protocol, *p.Username, p.Address)
	}
	conn, err := socks.Dial(proxyURL)("tcp", host)
	if err != nil {
		return nil, fmt.Errorf("socks4 dial %s via %s: %w", host, p.Address, err)
	}
	return conn, nil
}
