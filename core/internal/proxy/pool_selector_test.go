package proxy

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/alpkeskin/rota/core/internal/models"
	"github.com/alpkeskin/rota/core/pkg/logger"
)

type fakeRoutingLoader struct {
	mu       sync.Mutex
	loads    int
	snapshot *models.PoolRoutingSnapshot
	err      error
}

func (f *fakeRoutingLoader) LoadRoutingSnapshot(context.Context, int) (*models.PoolRoutingSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.loads++
	if f.err != nil {
		return nil, f.err
	}
	copySnap := *f.snapshot
	copySnap.Proxies = append([]*models.Proxy(nil), f.snapshot.Proxies...)
	return &copySnap, nil
}

func (f *fakeRoutingLoader) setSnapshot(s *models.PoolRoutingSnapshot) {
	f.mu.Lock()
	f.snapshot = s
	f.mu.Unlock()
}

func (f *fakeRoutingLoader) loadCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.loads
}

func TestPoolSelectorRefreshFromSnapshot(t *testing.T) {
	loader := &fakeRoutingLoader{snapshot: &models.PoolRoutingSnapshot{
		PoolID:         7,
		RotationMethod: "roundrobin",
		StickCount:     2,
		RoutingMode:    models.RoutingModeAutomatic,
		Proxies:        []*models.Proxy{testProxy(1, "a:1"), testProxy(2, "b:2")},
	}}
	sel := NewPoolSelector(loader, models.ProxyPool{ID: 7, RotationMethod: "random"})

	if err := sel.Refresh(context.Background()); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	for i, want := range []int{1, 2, 1} {
		p, err := sel.Select(context.Background())
		if err != nil || p.ID != want {
			t.Fatalf("select %d: got %v err=%v, want proxy %d", i, p, err, want)
		}
	}

	// Refresh picks up pool configuration changes (method + stick count).
	loader.setSnapshot(&models.PoolRoutingSnapshot{
		PoolID:         7,
		RotationMethod: "stick",
		StickCount:     2,
		RoutingMode:    models.RoutingModeAutomatic,
		Proxies:        []*models.Proxy{testProxy(1, "a:1"), testProxy(2, "b:2")},
	})
	if err := sel.Refresh(context.Background()); err != nil {
		t.Fatalf("second refresh: %v", err)
	}
	got := []int{}
	for i := 0; i < 4; i++ {
		p, err := sel.Select(context.Background())
		if err != nil {
			t.Fatalf("stick select: %v", err)
		}
		got = append(got, p.ID)
	}
	// After the first refresh the independent stick index starts at 0;
	// stick=2 serves proxy 1 twice then proxy 2 twice.
	if got[0] != got[1] || got[2] != got[3] || got[0] == got[2] {
		t.Fatalf("stick selections = %v, want pairs from two proxies", got)
	}

	// Manual state from the snapshot pins the proxy.
	pin := 2
	loader.setSnapshot(&models.PoolRoutingSnapshot{
		PoolID:              7,
		RotationMethod:      "roundrobin",
		RoutingMode:         models.RoutingModeManual,
		ManualActiveProxyID: &pin,
		Proxies:             []*models.Proxy{testProxy(1, "a:1"), testProxy(2, "b:2")},
	})
	if err := sel.Refresh(context.Background()); err != nil {
		t.Fatalf("manual refresh: %v", err)
	}
	p, err := sel.Select(context.Background())
	if err != nil || p.ID != 2 {
		t.Fatalf("manual select = %v err=%v, want proxy 2", p, err)
	}
}

func TestPoolSelectorEvictionSurvivesActiveRefreshAndClearsOnRecovery(t *testing.T) {
	loader := &fakeRoutingLoader{snapshot: &models.PoolRoutingSnapshot{
		PoolID:         7,
		RotationMethod: "roundrobin",
		RoutingMode:    models.RoutingModeAutomatic,
		Proxies:        []*models.Proxy{testProxy(1, "a:1"), testProxy(2, "b:2")},
	}}
	sel := NewPoolSelector(loader, models.ProxyPool{ID: 7, RotationMethod: "roundrobin"})
	if err := sel.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}

	for i := 0; i < proxyFailureThreshold; i++ {
		sel.RecordFailure(1)
	}
	if sel.HasActive() != true {
		t.Fatal("pool should still have proxy 2 selectable")
	}
	for i := 0; i < 5; i++ {
		p, err := sel.Select(context.Background())
		if err != nil || p.ID != 2 {
			t.Fatalf("after eviction: got %v err=%v, want proxy 2 only", p, err)
		}
	}

	// Refresh while DB still reports proxy 1 active/idle must not resurrect it.
	if err := sel.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if p, err := sel.Select(context.Background()); err != nil || p.ID != 2 {
		t.Fatalf("refresh resurrected evicted proxy: %v err=%v", p, err)
	}

	// DB marks proxy 1 failed -> it leaves the snapshot, clearing local eviction.
	loader.setSnapshot(&models.PoolRoutingSnapshot{
		PoolID:         7,
		RotationMethod: "roundrobin",
		RoutingMode:    models.RoutingModeAutomatic,
		Proxies:        []*models.Proxy{testProxy(2, "b:2")},
	})
	if err := sel.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Health check recovers proxy 1 (active again) -> selectable again.
	loader.setSnapshot(&models.PoolRoutingSnapshot{
		PoolID:         7,
		RotationMethod: "roundrobin",
		RoutingMode:    models.RoutingModeAutomatic,
		Proxies:        []*models.Proxy{testProxy(1, "a:1"), testProxy(2, "b:2")},
	})
	if err := sel.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	seen := map[int]bool{}
	for i := 0; i < 4; i++ {
		p, err := sel.Select(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		seen[p.ID] = true
	}
	if !seen[1] || !seen[2] {
		t.Fatalf("recovered proxy did not re-enter rotation: %v", seen)
	}
}

func TestSharedPoolSelectorAcrossUserChains(t *testing.T) {
	loader := &fakeRoutingLoader{snapshot: &models.PoolRoutingSnapshot{
		PoolID:         9,
		RotationMethod: "roundrobin",
		RoutingMode:    models.RoutingModeAutomatic,
		Proxies:        []*models.Proxy{testProxy(1, "a:1")},
	}}
	m := &UserAuthMiddleware{
		logger:        logger.New("error"),
		poolLoader:    loader,
		poolSelectors: make(map[int]*PoolSelector),
	}
	pool := models.ProxyPool{ID: 9, RotationMethod: "roundrobin"}

	first := m.sharedSelector(context.Background(), pool)
	second := m.sharedSelector(context.Background(), pool)
	if first != second {
		t.Fatal("sharedSelector returned two different modules for one pool")
	}
	if loader.loadCount() != 1 {
		t.Fatalf("initial loads = %d, want 1", loader.loadCount())
	}

	// A manual switch refreshes the shared module once, not once per user.
	m.RefreshPool(context.Background(), pool.ID)
	if loader.loadCount() != 2 {
		t.Fatalf("loads after RefreshPool = %d, want 2", loader.loadCount())
	}
}

func TestPoolSelectorRefreshErrorKeepsPreviousSnapshot(t *testing.T) {
	loader := &fakeRoutingLoader{snapshot: &models.PoolRoutingSnapshot{
		PoolID:         3,
		RotationMethod: "roundrobin",
		RoutingMode:    models.RoutingModeAutomatic,
		Proxies:        []*models.Proxy{testProxy(1, "a:1")},
	}}
	sel := NewPoolSelector(loader, models.ProxyPool{ID: 3, RotationMethod: "roundrobin"})
	if err := sel.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	loader.mu.Lock()
	loader.err = errors.New("db down")
	loader.mu.Unlock()
	if err := sel.Refresh(context.Background()); err == nil {
		t.Fatal("expected refresh error")
	}
	if p, err := sel.Select(context.Background()); err != nil || p.ID != 1 {
		t.Fatalf("previous snapshot lost on refresh error: %v err=%v", p, err)
	}
}

func TestDeletedPoolSelectorPrunedWhenUnreferenced(t *testing.T) {
	loader := &fakeRoutingLoader{snapshot: &models.PoolRoutingSnapshot{
		PoolID:         12,
		RotationMethod: "roundrobin",
		RoutingMode:    models.RoutingModeAutomatic,
		Deleted:        true,
	}}
	m := &UserAuthMiddleware{
		logger:        logger.New("error"),
		poolLoader:    loader,
		poolSelectors: make(map[int]*PoolSelector),
		cache:         make(map[string]userEntry),
	}
	sel := m.sharedSelector(context.Background(), models.ProxyPool{ID: 12, RotationMethod: "roundrobin"})
	if !sel.Deleted() {
		t.Fatal("selector should report deleted pool")
	}

	// A cached user chain still references the selector: keep it until the
	// chain cache entry is gone.
	m.cache["user"] = userEntry{chain: &PoolChain{selectors: []*PoolSelector{sel}}}
	m.pruneDeletedSelectors()
	if m.poolSelectors[12] != sel {
		t.Fatal("referenced deleted selector was pruned")
	}

	delete(m.cache, "user")
	m.pruneDeletedSelectors()
	if _, ok := m.poolSelectors[12]; ok {
		t.Fatal("unreferenced deleted selector was not pruned")
	}
}
