package proxy

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"

	"github.com/alpkeskin/rota/core/internal/models"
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

// proxyFailureThreshold is the number of consecutive failures that
// evicts a proxy from runtime pool routing. The database tracker uses
// the same threshold for durable proxy status.
const proxyFailureThreshold = 3

// PoolRoutingLoader is the seam that supplies a pool routing snapshot.
// *repository.PoolRepository implements it in production; tests inject
// an in-memory loader without a database.
type PoolRoutingLoader interface {
	LoadRoutingSnapshot(ctx context.Context, poolID int) (*models.PoolRoutingSnapshot, error)
}

// PoolSelector is the routing module for one pool. One instance is shared
// across every user chain that references the pool, so its snapshot,
// rotation counters, manual pin and eviction state exist once per pool.
type PoolSelector struct {
	loader PoolRoutingLoader
	poolID int

	method string // roundrobin | random | stick
	stick  int    // stick_count

	mu          sync.Mutex
	snapshot    []*models.Proxy // all active/idle members from the last refresh
	proxies     []*models.Proxy // selectable subset (snapshot minus evicted)
	rrIdx       int
	stickIdx    int
	stickServed int

	// Manual routing state, reloaded from the pool snapshot on every
	// Refresh (and pushed immediately after a switch).
	routingMode    string
	manualActiveID *int
	deleted        bool

	// Runtime eviction state is owned here (one state per pool) and
	// bounded by proxyFailureThreshold. A proxy evicted locally stays out
	// while its DB row remains active/idle in the snapshot; if the row
	// leaves active/idle and later returns (e.g. health check recovery),
	// the eviction is cleared.
	failStreak map[int]int
	evicted    map[int]bool
}

// NewPoolSelector creates the routing module for one pool.
func NewPoolSelector(loader PoolRoutingLoader, pool models.ProxyPool) *PoolSelector {
	return &PoolSelector{
		loader:      loader,
		poolID:      pool.ID,
		method:      pool.RotationMethod,
		stick:       pool.StickCount,
		routingMode: models.RoutingModeAutomatic,
		failStreak:  make(map[int]int),
		evicted:     make(map[int]bool),
	}
}

// Refresh reloads the pool snapshot through the loader.
func (ps *PoolSelector) Refresh(ctx context.Context) error {
	if ps.loader == nil {
		return fmt.Errorf("pool selector refresh: no routing loader for pool %d", ps.poolID)
	}
	snapshot, err := ps.loader.LoadRoutingSnapshot(ctx, ps.poolID)
	if err != nil {
		return fmt.Errorf("pool selector refresh: %w", err)
	}

	ps.mu.Lock()
	defer ps.mu.Unlock()

	if ps.evicted == nil {
		ps.evicted = make(map[int]bool)
	}
	if ps.failStreak == nil {
		ps.failStreak = make(map[int]int)
	}
	present := make(map[int]bool, len(snapshot.Proxies))
	for _, p := range snapshot.Proxies {
		present[p.ID] = true
	}

	// A locally evicted proxy that disappeared from active/idle has left
	// the routable state (health check failed it, removed it, or deleted
	// it). Clear the local marker so a later DB recovery can re-enter.
	for id := range ps.evicted {
		if !present[id] {
			delete(ps.evicted, id)
			delete(ps.failStreak, id)
		}
	}

	if snapshot.RotationMethod != "" {
		ps.method = snapshot.RotationMethod
	}
	if snapshot.StickCount > 0 {
		ps.stick = snapshot.StickCount
	}
	ps.routingMode = snapshot.RoutingMode
	ps.manualActiveID = cloneIntPtr(snapshot.ManualActiveProxyID)
	ps.deleted = snapshot.Deleted

	ps.snapshot = snapshot.Proxies
	proxies := make([]*models.Proxy, 0, len(snapshot.Proxies))
	for _, p := range snapshot.Proxies {
		if !ps.evicted[p.ID] {
			proxies = append(proxies, p)
		}
	}
	ps.proxies = proxies

	// fix out-of-bounds indices after refresh
	if ps.rrIdx >= len(ps.proxies) {
		ps.rrIdx = 0
	}
	if ps.stickIdx >= len(ps.proxies) {
		ps.stickIdx = 0
		ps.stickServed = 0
	}
	return nil
}

// HasActive returns true if the pool currently has at least one selectable proxy.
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
	return cloneIntPtr(ps.manualActiveID)
}

// Deleted reports whether the last refresh found the pool row missing.
func (ps *PoolSelector) Deleted() bool {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return ps.deleted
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
		for _, p := range ps.snapshot {
			if p.ID == *ps.manualActiveID {
				return p, true, nil
			}
		}
		// Tests and pre-refresh selectors may only populate proxies.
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

// RecordFailure records one failed runtime attempt for proxyID. After
// proxyFailureThreshold consecutive failures the proxy is removed from the
// selectable list. The pinned proxy of a manual pool is never evicted: manual
// mode must keep trying (and failing) on it until the operator switches.
func (ps *PoolSelector) RecordFailure(proxyID int) {
	ps.mu.Lock()
	defer ps.mu.Unlock()

	if ps.routingMode == models.RoutingModeManual && ps.manualActiveID != nil && *ps.manualActiveID == proxyID {
		return
	}
	if ps.failStreak == nil {
		ps.failStreak = make(map[int]int)
	}
	if ps.evicted == nil {
		ps.evicted = make(map[int]bool)
	}

	ps.failStreak[proxyID]++
	if ps.failStreak[proxyID] < proxyFailureThreshold {
		return
	}
	delete(ps.failStreak, proxyID)
	ps.evicted[proxyID] = true
	ps.removeProxyLocked(proxyID)
}

// RecordSuccess resets the consecutive-failure counter for a proxy.
func (ps *PoolSelector) RecordSuccess(proxyID int) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	delete(ps.failStreak, proxyID)
}

func (ps *PoolSelector) removeProxyLocked(proxyID int) {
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

func cloneIntPtr(p *int) *int {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}
