package repository

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"

	"github.com/alpkeskin/rota/core/internal/database"
	"github.com/alpkeskin/rota/core/internal/models"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestManualTargetIndex(t *testing.T) {
	ids := []int{10, 20, 30}
	cases := []struct {
		name       string
		active     *int
		op         string
		target     *int
		wantIdx    int
		wantErr    error
	}{
		{"next from middle", intPtr(20), ManualOpNext, nil, 2, nil},
		{"next wraps last to first", intPtr(30), ManualOpNext, nil, 0, nil},
		{"previous from middle", intPtr(20), ManualOpPrevious, nil, 0, nil},
		{"previous wraps first to last", intPtr(10), ManualOpPrevious, nil, 2, nil},
		{"next with no selection picks first", nil, ManualOpNext, nil, 0, nil},
		{"previous with no selection picks last", nil, ManualOpPrevious, nil, 2, nil},
		{"next with stale selection picks first", intPtr(99), ManualOpNext, nil, 0, nil},
		{"previous with stale selection picks last", intPtr(99), ManualOpPrevious, nil, 2, nil},
		{"select valid", intPtr(10), ManualOpSelect, intPtr(30), 2, nil},
		{"select same", intPtr(20), ManualOpSelect, intPtr(20), 1, nil},
		{"select not a member", intPtr(10), ManualOpSelect, intPtr(99), 0, ErrProxyNotInPool},
		{"select without target", intPtr(10), ManualOpSelect, nil, 0, ErrProxyNotInPool},
		{"unknown op", intPtr(10), "bogus", nil, 0, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			idx, err := manualTargetIndex(ids, tc.active, tc.op, tc.target)
			if tc.op == "bogus" {
				if err == nil {
					t.Fatal("expected error for unknown op")
				}
				return
			}
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("got err %v, want %v", err, tc.wantErr)
				}
				return
			}
			if err != nil || idx != tc.wantIdx {
				t.Fatalf("got idx=%d err=%v, want idx=%d", idx, err, tc.wantIdx)
			}
		})
	}

	if _, err := manualTargetIndex(nil, nil, ManualOpNext, nil); !errors.Is(err, ErrManualEmptyPool) {
		t.Fatalf("empty pool: got %v, want ErrManualEmptyPool", err)
	}
	// Single-member pool: next/previous stay on the only proxy.
	one := []int{42}
	for _, op := range []string{ManualOpNext, ManualOpPrevious} {
		idx, err := manualTargetIndex(one, intPtr(42), op, nil)
		if err != nil || idx != 0 {
			t.Fatalf("single member %s: idx=%d err=%v, want 0", op, idx, err)
		}
	}
}

func intPtr(v int) *int { return &v }

// --- DB-gated integration tests (ROTA_TEST_DSN) ---

const manualTestDDL = `
	CREATE TABLE IF NOT EXISTS proxies (
		id SERIAL PRIMARY KEY,
		address VARCHAR(255) NOT NULL,
		protocol VARCHAR(20) NOT NULL DEFAULT 'http',
		username VARCHAR(255),
		password TEXT,
		status VARCHAR(20) NOT NULL DEFAULT 'idle',
		requests BIGINT NOT NULL DEFAULT 0,
		successful_requests BIGINT NOT NULL DEFAULT 0,
		failed_requests BIGINT NOT NULL DEFAULT 0,
		avg_response_time INTEGER DEFAULT 0,
		last_check TIMESTAMP,
		last_error TEXT,
		country_code VARCHAR(3),
		country_name VARCHAR(100),
		region_name VARCHAR(100),
		city_name VARCHAR(100),
		isp VARCHAR(255),
		created_at TIMESTAMP NOT NULL DEFAULT NOW(),
		updated_at TIMESTAMP NOT NULL DEFAULT NOW()
	);
	CREATE TABLE IF NOT EXISTS proxy_pools (
		id SERIAL PRIMARY KEY,
		name VARCHAR(255) NOT NULL,
		rotation_method VARCHAR(30) NOT NULL DEFAULT 'roundrobin',
		routing_mode VARCHAR(10) NOT NULL DEFAULT 'automatic',
		manual_active_proxy_id INTEGER REFERENCES proxies(id) ON DELETE SET NULL,
		manual_force_disconnect BOOLEAN NOT NULL DEFAULT false,
		created_at TIMESTAMP NOT NULL DEFAULT NOW(),
		updated_at TIMESTAMP NOT NULL DEFAULT NOW()
	);
	CREATE TABLE IF NOT EXISTS pool_proxies (
		pool_id INTEGER NOT NULL REFERENCES proxy_pools(id) ON DELETE CASCADE,
		proxy_id INTEGER NOT NULL REFERENCES proxies(id) ON DELETE CASCADE,
		added_at TIMESTAMP NOT NULL DEFAULT NOW(),
		PRIMARY KEY (pool_id, proxy_id)
	);
`

type manualTestDB struct {
	Pool *pgxpool.Pool
	Repo *PoolRepository
}

func openManualTestDB(t *testing.T) *manualTestDB {
	t.Helper()
	dsn := os.Getenv("ROTA_TEST_DSN")
	if dsn == "" {
		t.Skip("ROTA_TEST_DSN not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		t.Fatalf("ping: %v", err)
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(ctx, manualTestDDL); err != nil {
		t.Fatalf("ddl: %v", err)
	}
	return &manualTestDB{Pool: pool, Repo: NewPoolRepository(&database.DB{Pool: pool})}
}

func (d *manualTestDB) insertProxy(t *testing.T, address, status string) int {
	t.Helper()
	var id int
	err := d.Pool.QueryRow(context.Background(),
		`INSERT INTO proxies (address, protocol, status) VALUES ($1,'http',$2) RETURNING id`,
		address, status).Scan(&id)
	if err != nil {
		t.Fatalf("insert proxy %s: %v", address, err)
	}
	t.Cleanup(func() {
		d.Pool.Exec(context.Background(), `DELETE FROM proxies WHERE id=$1`, id)
	})
	return id
}

func (d *manualTestDB) insertPool(t *testing.T, name string, memberIDs []int) int {
	t.Helper()
	ctx := context.Background()
	var id int
	if err := d.Pool.QueryRow(ctx,
		`INSERT INTO proxy_pools (name, rotation_method) VALUES ($1,'roundrobin') RETURNING id`, name).Scan(&id); err != nil {
		t.Fatalf("insert pool: %v", err)
	}
	t.Cleanup(func() { d.Pool.Exec(context.Background(), `DELETE FROM proxy_pools WHERE id=$1`, id) })
	for _, pid := range memberIDs {
		if _, err := d.Pool.Exec(ctx,
			`INSERT INTO pool_proxies (pool_id, proxy_id) VALUES ($1,$2)`, id, pid); err != nil {
			t.Fatalf("add member: %v", err)
		}
	}
	return id
}

func activeIDOf(t *testing.T, s *models.ManualRoutingState) int {
	t.Helper()
	if s.ManualActiveProxyID == nil {
		t.Fatalf("expected pinned proxy, got nil (state %+v)", s)
	}
	return *s.ManualActiveProxyID
}

func TestManualRoutingSwitchAndPersistence(t *testing.T) {
	d := openManualTestDB(t)
	ctx := context.Background()
	suffix := fmt.Sprint(os.Getpid())

	a := d.insertProxy(t, fmt.Sprintf("10.1.0.1:8001-%s", suffix), "active")
	b := d.insertProxy(t, fmt.Sprintf("10.1.0.2:8001-%s", suffix), "active")
	c := d.insertProxy(t, fmt.Sprintf("10.1.0.3:8001-%s", suffix), "idle")
	pool := d.insertPool(t, fmt.Sprintf("manual-test-%s", suffix), []int{a, b, c})

	// Default state is automatic (existing installations unaffected).
	state, err := d.Repo.GetRoutingState(ctx, pool)
	if err != nil {
		t.Fatalf("get routing state: %v", err)
	}
	if state.RoutingMode != models.RoutingModeAutomatic || state.ManualActiveProxyID != nil {
		t.Fatalf("default state = %+v, want automatic/nil", state)
	}

	// Enabling manual pins the first member (lowest proxy id).
	state, _, err = d.Repo.SetRoutingMode(ctx, pool, models.RoutingModeManual, nil)
	if err != nil {
		t.Fatalf("set manual: %v", err)
	}
	if state.RoutingMode != models.RoutingModeManual || activeIDOf(t, state) != a {
		t.Fatalf("after enable manual: %+v, want manual pinned %d", state, a)
	}
	if state.ActiveProxy == nil || state.ActiveProxy.ProxyID != a || !state.ActiveAvailable {
		t.Fatalf("active proxy details missing: %+v", state.ActiveProxy)
	}

	// Circular next/prev.
	steps := []struct {
		op   string
		want int
	}{
		{ManualOpNext, b}, {ManualOpNext, c}, {ManualOpNext, a},
		{ManualOpPrevious, c}, {ManualOpPrevious, b},
	}
	for _, s := range steps {
		state, err = d.Repo.SwitchManual(ctx, pool, s.op, nil)
		if err != nil {
			t.Fatalf("%s: %v", s.op, err)
		}
		if activeIDOf(t, state) != s.want {
			t.Fatalf("%s: pinned = %d, want %d", s.op, activeIDOf(t, state), s.want)
		}
	}

	// Direct select, including a non-member rejection.
	if state, err = d.Repo.SwitchManual(ctx, pool, ManualOpSelect, &c); err != nil || activeIDOf(t, state) != c {
		t.Fatalf("select c: state=%+v err=%v", state, err)
	}
	outsider := d.insertProxy(t, fmt.Sprintf("10.1.9.9:8001-%s", suffix), "active")
	if _, err := d.Repo.SwitchManual(ctx, pool, ManualOpSelect, &outsider); !errors.Is(err, ErrProxyNotInPool) {
		t.Fatalf("select outsider: got %v, want ErrProxyNotInPool", err)
	}
	// Failed select leaves the pinned proxy untouched.
	if state, _ = d.Repo.GetRoutingState(ctx, pool); activeIDOf(t, state) != c {
		t.Fatalf("pin changed after failed select: %+v", state)
	}

	// Persistence: a fresh repository over the same DB sees the pin.
	fresh := NewPoolRepository(&database.DB{Pool: d.Pool})
	state, err = fresh.GetRoutingState(ctx, pool)
	if err != nil || state.RoutingMode != models.RoutingModeManual || activeIDOf(t, state) != c {
		t.Fatalf("persisted state = %+v err=%v, want manual pinned %d", state, err, c)
	}

	// Back to automatic: rotation_method preserved, pin remembered.
	state, _, err = d.Repo.SetRoutingMode(ctx, pool, models.RoutingModeAutomatic, nil)
	if err != nil {
		t.Fatalf("set automatic: %v", err)
	}
	if state.RoutingMode != models.RoutingModeAutomatic || state.AutomaticMethod != "roundrobin" || activeIDOf(t, state) != c {
		t.Fatalf("automatic state = %+v", state)
	}

	// Re-enabling manual resumes the remembered pin (not first member).
	state, _, err = d.Repo.SetRoutingMode(ctx, pool, models.RoutingModeManual, nil)
	if err != nil || activeIDOf(t, state) != c {
		t.Fatalf("re-enable manual: %+v err=%v, want pin %d", state, err, c)
	}
}

func TestManualRoutingConcurrentSwitchesAreAtomic(t *testing.T) {
	d := openManualTestDB(t)
	ctx := context.Background()
	suffix := fmt.Sprint(os.Getpid())

	a := d.insertProxy(t, fmt.Sprintf("10.2.0.1:8001-%s", suffix), "active")
	b := d.insertProxy(t, fmt.Sprintf("10.2.0.2:8001-%s", suffix), "active")
	c := d.insertProxy(t, fmt.Sprintf("10.2.0.3:8001-%s", suffix), "active")
	pool := d.insertPool(t, fmt.Sprintf("manual-conc-%s", suffix), []int{a, b, c})
	if _, _, err := d.Repo.SetRoutingMode(ctx, pool, models.RoutingModeManual, nil); err != nil {
		t.Fatal(err)
	}

	// Three concurrent "next" switches must each advance exactly one
	// step (row lock serialises them), landing back on the start proxy.
	var wg sync.WaitGroup
	errs := make(chan error, 7)
	for i := 0; i < 7; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := d.Repo.SwitchManual(context.Background(), pool, ManualOpNext, nil); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent switch failed: %v", err)
	}
	state, err := d.Repo.GetRoutingState(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	// 7 steps from a over [a,b,c]: a->b->c->a->b->c->a->b
	if got := activeIDOf(t, state); got != b {
		t.Fatalf("after 7 concurrent nexts pinned = %d, want %d (atomic single steps)", got, b)
	}
}

func TestManualRoutingIsolationEmptyAndUnavailable(t *testing.T) {
	d := openManualTestDB(t)
	ctx := context.Background()
	suffix := fmt.Sprint(os.Getpid())

	a := d.insertProxy(t, fmt.Sprintf("10.3.0.1:8001-%s", suffix), "active")
	other := d.insertProxy(t, fmt.Sprintf("10.3.0.2:8001-%s", suffix), "failed")
	p1 := d.insertPool(t, fmt.Sprintf("manual-iso1-%s", suffix), []int{a})
	p2 := d.insertPool(t, fmt.Sprintf("manual-iso2-%s", suffix), []int{other})
	empty := d.insertPool(t, fmt.Sprintf("manual-empty-%s", suffix), nil)

	// Switching pool 1 must not affect pool 2.
	if _, _, err := d.Repo.SetRoutingMode(ctx, p1, models.RoutingModeManual, nil); err != nil {
		t.Fatal(err)
	}
	s2, err := d.Repo.GetRoutingState(ctx, p2)
	if err != nil || s2.RoutingMode != models.RoutingModeAutomatic || s2.ManualActiveProxyID != nil {
		t.Fatalf("pool 2 affected by pool 1 switch: %+v err=%v", s2, err)
	}

	// Empty pool: manual can be enabled (nothing pinned), switching
	// reports the empty pool instead of inventing an upstream.
	if state, _, err := d.Repo.SetRoutingMode(ctx, empty, models.RoutingModeManual, nil); err != nil || state.ManualActiveProxyID != nil {
		t.Fatalf("empty pool manual enable: %+v err=%v", state, err)
	}
	if _, err := d.Repo.SwitchManual(ctx, empty, ManualOpNext, nil); !errors.Is(err, ErrManualEmptyPool) {
		t.Fatalf("empty pool next: got %v, want ErrManualEmptyPool", err)
	}

	// Unknown pool.
	if _, err := d.Repo.GetRoutingState(ctx, 0); !errors.Is(err, ErrPoolNotFound) {
		t.Fatalf("unknown pool: got %v, want ErrPoolNotFound", err)
	}
	if _, _, err := d.Repo.SetRoutingMode(ctx, p1, "bogus", nil); !errors.Is(err, ErrInvalidRoutingMode) {
		t.Fatalf("invalid mode: got %v, want ErrInvalidRoutingMode", err)
	}

	// Pinned proxy removed from the pool: state reports it unavailable
	// (pin kept, no silent substitute).
	if _, err := d.Pool.Exec(ctx, `DELETE FROM pool_proxies WHERE pool_id=$1 AND proxy_id=$2`, p1, a); err != nil {
		t.Fatal(err)
	}
	state, err := d.Repo.GetRoutingState(ctx, p1)
	if err != nil {
		t.Fatal(err)
	}
	if activeIDOf(t, state) != a || state.ActiveProxy != nil || state.ActiveAvailable {
		t.Fatalf("removed pin state = %+v, want pin %d with no active proxy", state, a)
	}

	// Force-disconnect default persists.
	f := true
	if state, _, err := d.Repo.SetRoutingMode(ctx, p1, models.RoutingModeManual, &f); err != nil || !state.ManualForceDisconnect {
		t.Fatalf("set force disconnect: %+v err=%v", state, err)
	}

	// Deleted pinned proxy: the FK clears the pin (no silent substitute).
	if _, _, err := d.Repo.SetRoutingMode(ctx, p2, models.RoutingModeManual, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Pool.Exec(ctx, `DELETE FROM proxies WHERE id=$1`, other); err != nil {
		t.Fatal(err)
	}
	state, err = d.Repo.GetRoutingState(ctx, p2)
	if err != nil {
		t.Fatal(err)
	}
	if state.RoutingMode != models.RoutingModeManual || state.ManualActiveProxyID != nil || state.ActiveProxy != nil {
		t.Fatalf("after deleting pinned proxy: %+v, want manual mode with cleared pin", state)
	}
}
