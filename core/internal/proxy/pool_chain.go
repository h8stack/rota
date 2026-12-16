package proxy

import (
	"context"
	"fmt"
	"net"
	"net/http"

	"github.com/alpkeskin/rota/core/internal/models"
	"github.com/alpkeskin/rota/core/pkg/logger"
)

// PoolChain holds an ordered list of references to shared per-pool
// routing modules for a user: index 0 = main pool, 1..N = fallback pools.
// The selectors are owned by UserAuthMiddleware and shared across users,
// so rotation, manual pin and eviction state exist once per pool.
type PoolChain struct {
	selectors []*PoolSelector
	logger    *logger.Logger
	maxRetry  int // total upstream attempts across all pools

	// registry (optional) tracks CONNECT tunnels per pool from the
	// moment the upstream dial succeeds, so a manual force-disconnect
	// also catches tunnels still being established. The handler adds
	// the client conn as a peer after hijack.
	registry *ConnectionRegistry

	recorder *OutcomeRecorder
}

// SetConnectionRegistry attaches the shared connection registry.
func (c *PoolChain) SetConnectionRegistry(r *ConnectionRegistry) {
	c.registry = r
}

// SetOutcomeRecorder attaches the shared outcome recorder.
func (c *PoolChain) SetOutcomeRecorder(r *OutcomeRecorder) {
	c.recorder = r
}

// NewPoolChain builds a PoolChain from shared per-pool selectors in
// priority order (main pool first, then fallback pools).
func NewPoolChain(selectors []*PoolSelector, maxRetry int, log *logger.Logger) *PoolChain {
	return &PoolChain{
		selectors: selectors,
		logger:    log,
		maxRetry:  maxRetry,
	}
}

// HasSelectors reports whether the chain has at least one pool. A user
// with no main/fallback pools resolves to an empty chain; the handler
// treats that as "no pool configured" and uses global rotation (the
// behaviour the Users page promises) instead of failing every request.
func (c *PoolChain) HasSelectors() bool {
	return c != nil && len(c.selectors) > 0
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

// SendWithRetry attempts to forward an HTTP request through the chain
// using the shared upstream router.
func (c *PoolChain) SendWithRetry(
	req *http.Request,
	ctx context.Context,
	rotationSettings *models.RotationSettings,
	log *logger.Logger,
) (*http.Response, *models.Proxy, error) {
	router := newUpstreamRouter(c, poolRoutingPolicy(rotationSettings, c.maxRetry), log, c.recorder)
	return router.SendHTTP(req, ctx)
}

// ConnectWithRetry establishes a TCP tunnel (HTTPS CONNECT) through the
// chain using the shared upstream router. It returns the tunnel conn, the
// proxy that supplied it, and that proxy's pool id (the routing scope used
// for force-disconnect).
func (c *PoolChain) ConnectWithRetry(
	host string,
	ctx context.Context,
	rotationSettings *models.RotationSettings,
	log *logger.Logger,
) (net.Conn, *models.Proxy, int, error) {
	router := newUpstreamRouter(c, poolRoutingPolicy(rotationSettings, c.maxRetry), log, c.recorder)
	return router.Connect(host, ctx)
}

// routeSource implementation for PoolChain.

func (c *PoolChain) next(ctx context.Context, tried map[int]bool) (routeCandidate, error) {
	p, selIdx, manual, err := c.pickProxy(ctx, tried)
	if err != nil {
		return routeCandidate{}, err
	}
	scope := 0
	if selIdx >= 0 && selIdx < len(c.selectors) {
		scope = c.selectors[selIdx].poolID
	}
	return routeCandidate{proxy: p, manual: manual, scope: scope, selectorIdx: selIdx}, nil
}

func (c *PoolChain) onFailure(candidate routeCandidate) {
	if candidate.selectorIdx >= 0 && candidate.selectorIdx < len(c.selectors) {
		c.selectors[candidate.selectorIdx].RecordFailure(candidate.proxy.ID)
	}
}

func (c *PoolChain) onSuccess(candidate routeCandidate) {
	if candidate.selectorIdx >= 0 && candidate.selectorIdx < len(c.selectors) {
		c.selectors[candidate.selectorIdx].RecordSuccess(candidate.proxy.ID)
	}
}

func (c *PoolChain) onTunnelConnected(candidate routeCandidate, conn net.Conn) {
	if c.registry != nil {
		c.registry.Register(candidate.scope, candidate.proxy.ID, conn)
	}
}
