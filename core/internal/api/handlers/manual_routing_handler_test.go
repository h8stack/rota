package handlers

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/alpkeskin/rota/core/internal/database"
	"github.com/alpkeskin/rota/core/internal/models"
	"github.com/alpkeskin/rota/core/internal/repository"
	"github.com/alpkeskin/rota/core/pkg/logger"
	"github.com/go-chi/chi/v5"
)

// DB-gated handler integration test for the manual routing endpoints.
// Auth (401 without JWT) is enforced by JWTMiddleware on the
// /api/v1 group in api/server.go, like every other management route;
// this test exercises the handler itself behind a bare chi router.
func TestManualRoutingHandler(t *testing.T) {
	pool := openHandlerTestDB(t)
	ctx := context.Background()

	if _, err := pool.Exec(ctx, `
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
		);`); err != nil {
		t.Fatalf("ddl: %v", err)
	}

	suffix := fmt.Sprint(os.Getpid())
	insertProxy := func(addr string) int {
		t.Helper()
		var id int
		if err := pool.QueryRow(ctx,
			`INSERT INTO proxies (address, protocol, status) VALUES ($1,'http','active') RETURNING id`, addr).Scan(&id); err != nil {
			t.Fatalf("insert proxy: %v", err)
		}
		t.Cleanup(func() { pool.Exec(context.Background(), `DELETE FROM proxies WHERE id=$1`, id) })
		return id
	}
	a := insertProxy(fmt.Sprintf("10.4.0.1:8001-%s", suffix))
	b := insertProxy(fmt.Sprintf("10.4.0.2:8001-%s", suffix))
	outsider := insertProxy(fmt.Sprintf("10.4.9.9:8001-%s", suffix))

	insertPool := func(name string, members []int) int {
		t.Helper()
		var id int
		if err := pool.QueryRow(ctx,
			`INSERT INTO proxy_pools (name, rotation_method) VALUES ($1,'random') RETURNING id`, name).Scan(&id); err != nil {
			t.Fatalf("insert pool: %v", err)
		}
		t.Cleanup(func() { pool.Exec(context.Background(), `DELETE FROM proxy_pools WHERE id=$1`, id) })
		for _, m := range members {
			if _, err := pool.Exec(ctx, `INSERT INTO pool_proxies (pool_id, proxy_id) VALUES ($1,$2)`, id, m); err != nil {
				t.Fatalf("add member: %v", err)
			}
		}
		return id
	}
	poolID := insertPool(fmt.Sprintf("handler-manual-%s", suffix), []int{a, b})
	emptyID := insertPool(fmt.Sprintf("handler-empty-%s", suffix), nil)

	repo := repository.NewPoolRepository(&database.DB{Pool: pool})
	h := NewManualRoutingHandler(repo, logger.New("error"))
	type notifyCall struct {
		poolID  int
		refresh bool
		force   bool
	}
	var calls []notifyCall
	h.SetNotifier(func(_ context.Context, id int, refresh bool, force bool) int {
		calls = append(calls, notifyCall{id, refresh, force})
		if force {
			return 3
		}
		return 0
	})

	router := chi.NewRouter()
	router.Get("/pools/{id}/routing", h.GetRouting)
	router.Put("/pools/{id}/routing/mode", h.SetMode)
	router.Post("/pools/{id}/routing/next", h.NextProxy)
	router.Post("/pools/{id}/routing/previous", h.PrevProxy)
	router.Post("/pools/{id}/routing/select", h.SelectProxy)
	router.Post("/pools/{id}/routing/disconnect", h.Disconnect)

	do := func(method, path, body string) (*httptest.ResponseRecorder, models.ManualRoutingResponse) {
		t.Helper()
		var rdr *strings.Reader
		if body != "" {
			rdr = strings.NewReader(body)
		} else {
			rdr = strings.NewReader("")
		}
		req := httptest.NewRequest(method, path, rdr)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		var resp models.ManualRoutingResponse
		if rec.Code == http.StatusOK {
			if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
				t.Fatalf("%s %s: decode response: %v (body %s)", method, path, err, rec.Body.String())
			}
			// rec.Body consumed by decode; fine for assertions below.
			return rec, resp
		}
		return rec, resp
	}

	// Unknown pool / invalid id.
	if rec, _ := do("GET", "/pools/987654321/routing", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("unknown pool: got %d, want 404", rec.Code)
	}
	if rec, _ := do("GET", "/pools/abc/routing", ""); rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid id: got %d, want 400", rec.Code)
	}

	// Default: automatic, nothing pinned, automatic method preserved.
	rec, state := do("GET", fmt.Sprintf("/pools/%d/routing", poolID), "")
	if rec.Code != http.StatusOK || state.RoutingMode != models.RoutingModeAutomatic ||
		state.ManualActiveProxyID != nil || state.AutomaticMethod != "random" {
		t.Fatalf("default state: code=%d state=%+v", rec.Code, state)
	}
	if len(calls) != 0 {
		t.Fatalf("GET must not notify proxy engine, calls=%v", calls)
	}

	// Invalid mode rejected.
	if rec, _ := do("PUT", fmt.Sprintf("/pools/%d/routing/mode", poolID), `{"mode":"bogus"}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid mode: got %d, want 400", rec.Code)
	}

	// Enable manual with force-disconnect persisted + applied.
	rec, state = do("PUT", fmt.Sprintf("/pools/%d/routing/mode", poolID), `{"mode":"manual","force_disconnect":true}`)
	if rec.Code != http.StatusOK || state.RoutingMode != models.RoutingModeManual ||
		state.ManualActiveProxyID == nil || *state.ManualActiveProxyID != a ||
		!state.ManualForceDisconnect || state.TerminatedConnections != 3 {
		t.Fatalf("enable manual: code=%d state=%+v", rec.Code, state)
	}
	if state.ActiveProxy == nil || state.ActiveProxy.ProxyID != a {
		t.Fatalf("enable manual: active proxy = %+v, want %d", state.ActiveProxy, a)
	}
	last := calls[len(calls)-1]
	if !last.refresh || !last.force || last.poolID != poolID {
		t.Fatalf("notifier call after enable manual: %+v, want refresh+force for pool", last)
	}

	// Next (no body): stored force-disconnect applies.
	rec, state = do("POST", fmt.Sprintf("/pools/%d/routing/next", poolID), "")
	if rec.Code != http.StatusOK || *state.ManualActiveProxyID != b || state.TerminatedConnections != 3 {
		t.Fatalf("next: code=%d state=%+v", rec.Code, state)
	}

	// Next with explicit force_disconnect=false override: no termination.
	rec, state = do("POST", fmt.Sprintf("/pools/%d/routing/next", poolID), `{"force_disconnect":false}`)
	if rec.Code != http.StatusOK || *state.ManualActiveProxyID != a || state.TerminatedConnections != 0 {
		t.Fatalf("next override: code=%d state=%+v", rec.Code, state)
	}

	// Previous wraps a -> b.
	rec, state = do("POST", fmt.Sprintf("/pools/%d/routing/previous", poolID), `{"force_disconnect":false}`)
	if rec.Code != http.StatusOK || *state.ManualActiveProxyID != b {
		t.Fatalf("previous: code=%d state=%+v", rec.Code, state)
	}

	// Select: outsider rejected, member accepted.
	if rec, _ := do("POST", fmt.Sprintf("/pools/%d/routing/select", poolID), fmt.Sprintf(`{"proxy_id":%d}`, outsider)); rec.Code != http.StatusBadRequest {
		t.Fatalf("select outsider: got %d, want 400", rec.Code)
	}
	if rec, _ := do("POST", fmt.Sprintf("/pools/%d/routing/select", poolID), `{}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("select without proxy_id: got %d, want 400", rec.Code)
	}
	rec, state = do("POST", fmt.Sprintf("/pools/%d/routing/select", poolID), fmt.Sprintf(`{"proxy_id":%d,"force_disconnect":false}`, a))
	if rec.Code != http.StatusOK || *state.ManualActiveProxyID != a {
		t.Fatalf("select member: code=%d state=%+v", rec.Code, state)
	}

	// Disconnect-only: terminates (stub returns 3), pin unchanged.
	rec, state = do("POST", fmt.Sprintf("/pools/%d/routing/disconnect", poolID), "")
	if rec.Code != http.StatusOK || state.TerminatedConnections != 3 || *state.ManualActiveProxyID != a {
		t.Fatalf("disconnect: code=%d state=%+v", rec.Code, state)
	}
	last = calls[len(calls)-1]
	if last.refresh || !last.force {
		t.Fatalf("disconnect notifier call: %+v, want no refresh + force", last)
	}

	// Same-mode PUT only persists the force-disconnect default; it
	// must not terminate tunnels (no mode change).
	rec, state = do("PUT", fmt.Sprintf("/pools/%d/routing/mode", poolID), `{"mode":"manual","force_disconnect":true}`)
	if rec.Code != http.StatusOK || state.TerminatedConnections != 0 || !state.ManualForceDisconnect {
		t.Fatalf("same-mode force persist: code=%d state=%+v, want 200/0 terminated/force persisted", rec.Code, state)
	}

	// Back to automatic (mode change with stored force on terminates).
	rec, state = do("PUT", fmt.Sprintf("/pools/%d/routing/mode", poolID), `{"mode":"automatic"}`)
	if rec.Code != http.StatusOK || state.RoutingMode != models.RoutingModeAutomatic {
		t.Fatalf("back to automatic: code=%d state=%+v", rec.Code, state)
	}

	// Empty pool: next conflicts, nothing is invented.
	if rec, _ := do("POST", fmt.Sprintf("/pools/%d/routing/next", emptyID), ""); rec.Code != http.StatusConflict {
		t.Fatalf("empty pool next: got %d, want 409", rec.Code)
	}
}
