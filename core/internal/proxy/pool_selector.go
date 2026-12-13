package proxy

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"

	"github.com/alpkeskin/rota/core/internal/database"
	"github.com/alpkeskin/rota/core/internal/models"
	"github.com/jackc/pgx/v5"
)

// Manual-mode selection errors. In manual mode a pool never silently
// falls back to another proxy: these errors surface to the client as a
// connection error until the operator switches manually.
var (
	// ErrManualNoActiveProxy: manual mode is on but nothing is pinned.
	ErrManualNoActiveProxy = errors.New("manual routing: no active proxy selected")
	// ErrManualProxyUnavailable: the pinned proxy is not currently
	// routable (removed from the pool, deleted, or in a failed state).
	ErrManualProxyUnavailable = errors.New("manual routing: active proxy unavailable")
)

// PoolSelector selects a proxy from a specific pool using the pool's rotation strategy.
// It keeps in-memory state (round-robin index, stick counters) per pool instance.
type PoolSelector struct {
	db     *database.DB
	poolID int
	method string // roundrobin | random | stick
	stick  int    // stick_count

	mu          sync.Mutex
	proxies     []*models.Proxy
	rrIdx       int
	stickIdx    int
	stickServed int

	// Manual routing state, reloaded from proxy_pools on every Refresh
	// (and pushed immediately by RefreshPoolSelectors after a switch).
	routingMode    string
	manualActiveID *int
}

// NewPoolSelector creates a PoolSelector for the given pool.
func NewPoolSelector(db *database.DB, pool models.ProxyPool) *PoolSelector {
	return &PoolSelector{
		db:     db,
		poolID: pool.ID,
		method: pool.RotationMethod,
		stick:  pool.StickCount,
	}
}

// Refresh reloads only active/idle proxies that belong to this pool.
func (ps *PoolSelector) Refresh(ctx context.Context) error {
	rows, err := ps.db.Pool.Query(ctx, `
		SELECT p.id, p.address, p.protocol, p.username, p.password,
		       p.status, p.requests, p.successful_requests, p.failed_requests,
		       p.avg_response_time, p.last_check, p.last_error, p.created_at, p.updated_at
		FROM proxies p
		JOIN pool_proxies pp ON pp.proxy_id = p.id
		WHERE pp.pool_id = $1
		  AND p.status IN ('active', 'idle')
		ORDER BY p.id
	`, ps.poolID)
	if err != nil {
		return fmt.Errorf("pool selector refresh: %w", err)
	}
	defer rows.Close()

	var proxies []*models.Proxy
	for rows.Next() {
		var p models.Proxy
		err := rows.Scan(
			&p.ID, &p.Address, &p.Protocol, &p.Username, &p.Password,
			&p.Status, &p.Requests, &p.SuccessfulRequests, &p.FailedRequests,
			&p.AvgResponseTime, &p.LastCheck, &p.LastError, &p.CreatedAt, &p.UpdatedAt,
		)
		if err != nil {
			return fmt.Errorf("pool selector scan: %w", err)
		}
		proxies = append(proxies, &p)
	}

	// Reload manual routing state so a dashboard/API switch takes
	// effect here on the next selector refresh at the latest.
	var mode string
	var activeID *int
	err = ps.db.Pool.QueryRow(ctx, `
		SELECT COALESCE(routing_mode,'automatic'), manual_active_proxy_id
		FROM proxy_pools WHERE id = $1`, ps.poolID).Scan(&mode, &activeID)
	if errors.Is(err, pgx.ErrNoRows) {
		// Pool was deleted: fall through with automatic/nil so the
		// (now empty) proxy list below still replaces the stale one
		// instead of erroring refresh forever on the cached chain.
		mode = models.RoutingModeAutomatic
		activeID = nil
	} else if err != nil {
		return fmt.Errorf("pool selector routing state: %w", err)
	}

	ps.mu.Lock()
	ps.routingMode = mode
	ps.manualActiveID = activeID
	ps.proxies = proxies
	// fix out-of-bounds indices after refresh
	if ps.rrIdx >= len(proxies) {
		ps.rrIdx = 0
	}
	if ps.stickIdx >= len(proxies) {
		ps.stickIdx = 0
		ps.stickServed = 0
	}
	ps.mu.Unlock()
	return nil
}

// HasActive returns true if the pool currently has at least one active/idle proxy.
func (ps *PoolSelector) HasActive() bool {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return len(ps.proxies) > 0
}

// IsManual reports whether the pool is currently in manual routing mode.
func (ps *PoolSelector) IsManual() bool {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return ps.routingMode == models.RoutingModeManual
}

// ManualActiveID returns a copy of the pinned proxy id, or nil.
func (ps *PoolSelector) ManualActiveID() *int {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if ps.manualActiveID == nil {
		return nil
	}
	id := *ps.manualActiveID
	return &id
}

// Select picks the next proxy according to the pool's rotation method.
// In manual mode it always returns the pinned proxy — never another
// one — and errors when there is no usable pinned proxy.
func (ps *PoolSelector) Select(ctx context.Context) (*models.Proxy, error) {
	p, _, err := ps.selectWithManualFlag(ctx)
	return p, err
}

// selectWithManualFlag is Select plus whether the choice came from
// manual mode, captured under the same lock acquisition as the
// selection itself — so a concurrent mode flip cannot make a caller
// treat an automatic pick as manual (or vice versa).
func (ps *PoolSelector) selectWithManualFlag(_ context.Context) (*models.Proxy, bool, error) {
	ps.mu.Lock()
	defer ps.mu.Unlock()

	if ps.routingMode == models.RoutingModeManual {
		if ps.manualActiveID == nil {
			return nil, false, fmt.Errorf("pool %d: %w", ps.poolID, ErrManualNoActiveProxy)
		}
		for _, p := range ps.proxies {
			if p.ID == *ps.manualActiveID {
				return p, true, nil
			}
		}
		return nil, false, fmt.Errorf("pool %d: pinned proxy %d: %w", ps.poolID, *ps.manualActiveID, ErrManualProxyUnavailable)
	}

	if len(ps.proxies) == 0 {
		return nil, false, fmt.Errorf("pool %d has no active proxies", ps.poolID)
	}

	switch ps.method {
	case "random":
		// math/rand/v2: per-goroutine, lock-free; crypto randomness isn't needed
		// for pool load balancing (matches RandomSelector).
		return ps.proxies[rand.IntN(len(ps.proxies))], false, nil

	case "stick":
		p := ps.proxies[ps.stickIdx]
		ps.stickServed++
		if ps.stick <= 0 {
			ps.stick = 10
		}
		if ps.stickServed >= ps.stick {
			// advance to next proxy round-robin style
			ps.stickIdx = (ps.stickIdx + 1) % len(ps.proxies)
			ps.stickServed = 0
		}
		return p, false, nil

	default: // roundrobin
		p := ps.proxies[ps.rrIdx]
		ps.rrIdx = (ps.rrIdx + 1) % len(ps.proxies)
		return p, false, nil
	}
}

// RemoveProxy removes a specific proxy from the in-memory list (called after failure).
// The pinned proxy of a manual pool is never evicted here: manual mode
// must keep trying (and failing) on it until the operator switches.
func (ps *PoolSelector) RemoveProxy(proxyID int) {
	ps.mu.Lock()
	defer ps.mu.Unlock()

	if ps.routingMode == models.RoutingModeManual && ps.manualActiveID != nil && *ps.manualActiveID == proxyID {
		return
	}

	filtered := ps.proxies[:0]
	for _, p := range ps.proxies {
		if p.ID != proxyID {
			filtered = append(filtered, p)
		}
	}
	ps.proxies = filtered

	// fix indices
	n := len(ps.proxies)
	if n == 0 {
		ps.rrIdx = 0
		ps.stickIdx = 0
		ps.stickServed = 0
	} else {
		if ps.rrIdx >= n {
			ps.rrIdx = 0
		}
		if ps.stickIdx >= n {
			ps.stickIdx = 0
			ps.stickServed = 0
		}
	}
}
