package proxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alpkeskin/rota/core/internal/models"
	"github.com/alpkeskin/rota/core/pkg/logger"
)

func testProxy(id int, address string) *models.Proxy {
	return &models.Proxy{ID: id, Address: address, Protocol: "http", Status: "active"}
}

// newManualTestSelector builds a PoolSelector with in-memory state
// (no DB), as Refresh would have loaded it.
func newManualTestSelector(poolID int, method string, proxies []*models.Proxy, mode string, activeID *int) *PoolSelector {
	return &PoolSelector{
		poolID:         poolID,
		method:         method,
		proxies:        proxies,
		snapshot:       proxies,
		routingMode:    mode,
		manualActiveID: activeID,
		failStreak:     make(map[int]int),
		evicted:        make(map[int]bool),
	}
}

func intPtr(v int) *int { return &v }

// startMockUpstream starts an HTTP server that acts as an upstream
// HTTP proxy: it answers every request with its name and counts hits.
func startMockUpstream(t *testing.T, name string) (addr string, hits *atomic.Int32) {
	t.Helper()
	hits = &atomic.Int32{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		fmt.Fprintf(w, "upstream-%s", name)
	}))
	t.Cleanup(srv.Close)
	return strings.TrimPrefix(srv.URL, "http://"), hits
}

// closedPort returns a localhost address that refuses connections.
func closedPort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	ln.Close()
	return addr
}

func TestPoolSelectorManualAlwaysPinned(t *testing.T) {
	proxies := []*models.Proxy{testProxy(1, "10.0.0.1:8080"), testProxy(2, "10.0.0.2:8080"), testProxy(3, "10.0.0.3:8080")}
	sel := newManualTestSelector(7, "roundrobin", proxies, models.RoutingModeManual, intPtr(2))

	for i := 0; i < 10000; i++ {
		p, err := sel.Select(context.Background())
		if err != nil || p.ID != 2 {
			t.Fatalf("select %d: got %+v err %v, want proxy 2", i, p, err)
		}
	}

	// Concurrent selections must all return the pinned proxy.
	var wg sync.WaitGroup
	for g := 0; g < 50; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				p, err := sel.Select(context.Background())
				if err != nil || p.ID != 2 {
					t.Errorf("concurrent select: got %+v err %v, want proxy 2", p, err)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestPoolSelectorManualNoActive(t *testing.T) {
	sel := newManualTestSelector(7, "roundrobin", []*models.Proxy{testProxy(1, "a:1")}, models.RoutingModeManual, nil)
	if _, err := sel.Select(context.Background()); !errors.Is(err, ErrManualNoActiveProxy) {
		t.Fatalf("expected ErrManualNoActiveProxy, got %v", err)
	}
}

func TestPoolSelectorManualUnavailable(t *testing.T) {
	// Pinned proxy not in the routable (active/idle) list: failed,
	// deleted, or removed from the pool.
	sel := newManualTestSelector(7, "roundrobin", []*models.Proxy{testProxy(1, "a:1")}, models.RoutingModeManual, intPtr(99))
	if _, err := sel.Select(context.Background()); !errors.Is(err, ErrManualProxyUnavailable) {
		t.Fatalf("expected ErrManualProxyUnavailable, got %v", err)
	}

	empty := newManualTestSelector(8, "roundrobin", nil, models.RoutingModeManual, intPtr(1))
	if _, err := empty.Select(context.Background()); !errors.Is(err, ErrManualProxyUnavailable) {
		t.Fatalf("empty manual pool: expected ErrManualProxyUnavailable, got %v", err)
	}
}

func TestPoolSelectorManualNotEvicted(t *testing.T) {
	sel := newManualTestSelector(7, "roundrobin",
		[]*models.Proxy{testProxy(1, "a:1"), testProxy(2, "b:2")},
		models.RoutingModeManual, intPtr(1))
	for i := 0; i < proxyFailureThreshold; i++ {
		sel.RecordFailure(1)
	}
	p, err := sel.Select(context.Background())
	if err != nil || p.ID != 1 {
		t.Fatalf("manual active must survive runtime failures: got %+v err %v", p, err)
	}
}

func TestPoolSelectorAutomaticStillRotates(t *testing.T) {
	proxies := []*models.Proxy{testProxy(1, "a:1"), testProxy(2, "b:2"), testProxy(3, "c:3")}
	sel := newManualTestSelector(7, "roundrobin", proxies, models.RoutingModeAutomatic, nil)
	want := []int{1, 2, 3, 1, 2, 3, 1}
	for i, w := range want {
		p, err := sel.Select(context.Background())
		if err != nil || p.ID != w {
			t.Fatalf("roundrobin %d: got %+v err %v, want %d", i, p, err, w)
		}
	}

	stick := newManualTestSelector(8, "stick", proxies, models.RoutingModeAutomatic, nil)
	stick.stick = 2
	wantStick := []int{1, 1, 2, 2, 3, 3, 1}
	for i, w := range wantStick {
		p, err := stick.Select(context.Background())
		if err != nil || p.ID != w {
			t.Fatalf("stick %d: got %+v err %v, want %d", i, p, err, w)
		}
	}
}

func testChain(selectors ...*PoolSelector) *PoolChain {
	return &PoolChain{
		selectors: selectors,
		logger:    logger.New("error"),
		maxRetry:  5,
	}
}

func proxyRequest(t *testing.T) *http.Request {
	t.Helper()
	req, err := http.NewRequest("GET", "http://example.com/", nil)
	if err != nil {
		t.Fatal(err)
	}
	return req
}

func TestPoolChainManualRetainsUpstream(t *testing.T) {
	addrA, hitsA := startMockUpstream(t, "a")
	addrB, hitsB := startMockUpstream(t, "b")

	main := newManualTestSelector(1, "roundrobin",
		[]*models.Proxy{testProxy(11, addrA), testProxy(12, addrB)},
		models.RoutingModeManual, intPtr(11))
	fallback := newManualTestSelector(2, "roundrobin",
		[]*models.Proxy{testProxy(12, addrB)}, models.RoutingModeAutomatic, nil)
	chain := testChain(main, fallback)
	settings := &models.RotationSettings{Timeout: 5}

	// Sequential requests always go to the pinned proxy.
	for i := 0; i < 20; i++ {
		resp, proxy, err := chain.SendWithRetry(proxyRequest(t), context.Background(), settings, logger.New("error"))
		if err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if proxy == nil || proxy.ID != 11 || string(body) != "upstream-a" {
			t.Fatalf("request %d: got proxy %v body %q, want pinned upstream a", i, proxy, body)
		}
	}

	// Concurrent requests too.
	var wg sync.WaitGroup
	for g := 0; g < 20; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req, _ := http.NewRequest("GET", "http://example.com/", nil)
			resp, proxy, err := chain.SendWithRetry(req, context.Background(), settings, logger.New("error"))
			if err != nil || proxy == nil || proxy.ID != 11 {
				t.Errorf("concurrent: got proxy %v err %v, want 11", proxy, err)
				return
			}
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}()
	}
	wg.Wait()

	if hitsA.Load() != 40 {
		t.Fatalf("pinned upstream hits = %d, want 40", hitsA.Load())
	}
	if hitsB.Load() != 0 {
		t.Fatalf("fallback upstream hits = %d, want 0 (manual must not rotate/fall back)", hitsB.Load())
	}
}

func TestPoolChainManualFailureDoesNotFallBack(t *testing.T) {
	addrB, hitsB := startMockUpstream(t, "b")
	badAddr := closedPort(t)

	main := newManualTestSelector(1, "roundrobin",
		[]*models.Proxy{testProxy(11, badAddr), testProxy(12, addrB)},
		models.RoutingModeManual, intPtr(11))
	fallback := newManualTestSelector(2, "roundrobin",
		[]*models.Proxy{testProxy(12, addrB)}, models.RoutingModeAutomatic, nil)
	chain := testChain(main, fallback)
	settings := &models.RotationSettings{Timeout: 5}

	_, _, err := chain.SendWithRetry(proxyRequest(t), context.Background(), settings, logger.New("error"))
	if err == nil {
		t.Fatal("expected error when pinned manual proxy is unreachable")
	}
	if !strings.Contains(err.Error(), "manual proxy") {
		t.Fatalf("expected manual proxy error, got %v", err)
	}
	if hitsB.Load() != 0 {
		t.Fatalf("fallback hits = %d, want 0 (no silent fallback in manual mode)", hitsB.Load())
	}
}

func TestPoolChainManualUnavailableDoesNotFallBack(t *testing.T) {
	addrB, hitsB := startMockUpstream(t, "b")

	main := newManualTestSelector(1, "roundrobin",
		[]*models.Proxy{testProxy(12, addrB)},
		models.RoutingModeManual, intPtr(99)) // pinned proxy not routable
	fallback := newManualTestSelector(2, "roundrobin",
		[]*models.Proxy{testProxy(12, addrB)}, models.RoutingModeAutomatic, nil)
	chain := testChain(main, fallback)
	settings := &models.RotationSettings{Timeout: 5}

	_, _, err := chain.SendWithRetry(proxyRequest(t), context.Background(), settings, logger.New("error"))
	if !errors.Is(err, ErrManualProxyUnavailable) {
		t.Fatalf("expected ErrManualProxyUnavailable, got %v", err)
	}
	if hitsB.Load() != 0 {
		t.Fatalf("fallback hits = %d, want 0", hitsB.Load())
	}
}

func TestPoolChainAutomaticFallsBack(t *testing.T) {
	// Regression: automatic pools keep the existing retry/failover
	// behaviour across pools.
	addrGood, hitsGood := startMockUpstream(t, "good")
	badAddr := closedPort(t)

	main := newManualTestSelector(1, "roundrobin",
		[]*models.Proxy{testProxy(11, badAddr)}, models.RoutingModeAutomatic, nil)
	fallback := newManualTestSelector(2, "roundrobin",
		[]*models.Proxy{testProxy(12, addrGood)}, models.RoutingModeAutomatic, nil)
	chain := testChain(main, fallback)
	settings := &models.RotationSettings{Timeout: 5}

	resp, proxy, err := chain.SendWithRetry(proxyRequest(t), context.Background(), settings, logger.New("error"))
	if err != nil {
		t.Fatalf("automatic fallback should succeed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if proxy == nil || proxy.ID != 12 || string(body) != "upstream-good" || hitsGood.Load() != 1 {
		t.Fatalf("got proxy=%v body=%q hits=%d, want fallback proxy 12", proxy, body, hitsGood.Load())
	}
}

// startMockConnectUpstream is a minimal HTTP CONNECT proxy: it
// accepts the tunnel, replies 200, and echoes one byte back.
func startMockConnectUpstream(t *testing.T) (addr string, hits *atomic.Int32) {
	t.Helper()
	hits = &atomic.Int32{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			http.Error(w, "only CONNECT", http.StatusBadRequest)
			return
		}
		hits.Add(1)
		hijacker, ok := w.(http.Hijacker)
		if !ok {
			return
		}
		conn, buf, err := hijacker.Hijack()
		if err != nil {
			return
		}
		defer conn.Close()
		buf.WriteString("HTTP/1.1 200 Connection Established\r\n\r\n")
		buf.Flush()
		io.Copy(conn, conn) // echo until the client goes away
	}))
	t.Cleanup(srv.Close)
	return strings.TrimPrefix(srv.URL, "http://"), hits
}

func TestPoolChainConnectManualAndRegistry(t *testing.T) {
	addrA, hitsA := startMockConnectUpstream(t)
	addrB, hitsB := startMockConnectUpstream(t)
	registry := NewConnectionRegistry()

	main := newManualTestSelector(1, "roundrobin",
		[]*models.Proxy{testProxy(11, addrA), testProxy(12, addrB)},
		models.RoutingModeManual, intPtr(11))
	fallback := newManualTestSelector(2, "roundrobin",
		[]*models.Proxy{testProxy(12, addrB)}, models.RoutingModeAutomatic, nil)
	chain := testChain(main, fallback)
	chain.SetConnectionRegistry(registry)
	settings := &models.RotationSettings{Timeout: 5}
	log := logger.New("error")

	conn, proxy, poolID, err := chain.ConnectWithRetry("example.com:443", context.Background(), settings, log)
	if err != nil {
		t.Fatalf("CONNECT via pinned proxy: %v", err)
	}
	if proxy == nil || proxy.ID != 11 || poolID != 1 {
		t.Fatalf("CONNECT proxy=%v pool=%d, want pinned 11 in pool 1", proxy, poolID)
	}
	// The chain registers the tunnel at dial success (before any
	// handler hijack), under the supplying pool's scope.
	if registry.Count(poolID) != 1 {
		t.Fatalf("registry count right after CONNECT = %d, want 1 (dial-time registration)", registry.Count(poolID))
	}
	if registry.Count(1) != 1 {
		t.Fatalf("registry pool 1 count = %d, want 1", registry.Count(1))
	}

	// Force-disconnecting pool 1 must kill this tunnel…
	if n := registry.TerminateScope(1); n != 1 {
		t.Fatalf("terminated = %d, want 1", n)
	}
	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := conn.Read(make([]byte, 1)); err == nil {
		t.Fatal("expected tunnel read to fail after force disconnect")
	}
	conn.Close()
	registry.Unregister(conn)

	if hitsA.Load() != 1 || hitsB.Load() != 0 {
		t.Fatalf("CONNECT hits A=%d B=%d, want A=1 B=0", hitsA.Load(), hitsB.Load())
	}
}

func TestPoolChainConnectManualFailureDoesNotFallBack(t *testing.T) {
	addrB, hitsB := startMockConnectUpstream(t)
	badAddr := closedPort(t)

	main := newManualTestSelector(1, "roundrobin",
		[]*models.Proxy{testProxy(11, badAddr)},
		models.RoutingModeManual, intPtr(11))
	fallback := newManualTestSelector(2, "roundrobin",
		[]*models.Proxy{testProxy(12, addrB)}, models.RoutingModeAutomatic, nil)
	chain := testChain(main, fallback)
	settings := &models.RotationSettings{Timeout: 5}

	_, _, _, err := chain.ConnectWithRetry("example.com:443", context.Background(), settings, logger.New("error"))
	if err == nil || !strings.Contains(err.Error(), "manual proxy") {
		t.Fatalf("expected manual CONNECT failure, got %v", err)
	}
	if hitsB.Load() != 0 {
		t.Fatalf("fallback CONNECT hits = %d, want 0", hitsB.Load())
	}
}

func TestPoolChainManualFallbackIsTerminal(t *testing.T) {
	settings := &models.RotationSettings{Timeout: 5}
	log := logger.New("error")

	// Automatic main pool is empty, manual fallback pins a good proxy,
	// automatic third pool must never be reached.
	addrGood, _ := startMockUpstream(t, "good")
	addrOther, hitsOther := startMockUpstream(t, "other")
	chain := testChain(
		newManualTestSelector(1, "roundrobin", nil, models.RoutingModeAutomatic, nil),
		newManualTestSelector(2, "roundrobin", []*models.Proxy{testProxy(21, addrGood)}, models.RoutingModeManual, intPtr(21)),
		newManualTestSelector(3, "roundrobin", []*models.Proxy{testProxy(31, addrOther)}, models.RoutingModeAutomatic, nil),
	)
	resp, proxy, err := chain.SendWithRetry(proxyRequest(t), context.Background(), settings, log)
	if err != nil {
		t.Fatalf("manual fallback should serve: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if proxy == nil || proxy.ID != 21 || string(body) != "upstream-good" || hitsOther.Load() != 0 {
		t.Fatalf("got proxy=%v body=%q otherHits=%d, want manual fallback proxy 21 only", proxy, body, hitsOther.Load())
	}

	// Manual fallback pinned proxy is down: fail, do not cascade to
	// the automatic third pool.
	badAddr := closedPort(t)
	chain = testChain(
		newManualTestSelector(1, "roundrobin", nil, models.RoutingModeAutomatic, nil),
		newManualTestSelector(2, "roundrobin", []*models.Proxy{testProxy(21, badAddr)}, models.RoutingModeManual, intPtr(21)),
		newManualTestSelector(3, "roundrobin", []*models.Proxy{testProxy(31, addrOther)}, models.RoutingModeAutomatic, nil),
	)
	before := hitsOther.Load()
	if _, _, err := chain.SendWithRetry(proxyRequest(t), context.Background(), settings, log); err == nil {
		t.Fatal("expected manual fallback failure to surface")
	}
	if hitsOther.Load() != before {
		t.Fatalf("automatic third pool hits changed (%d -> %d): manual fallback must be terminal", before, hitsOther.Load())
	}
}

// TestHandleConnectRegistersTunnelAndTerminates exercises the full
// handler wiring: CONNECT through a manual chain, tunnel registered
// under the pool scope with both ends, force-termination ends it.
func TestHandleConnectRegistersTunnelAndTerminates(t *testing.T) {
	mockAddr, _ := startMockConnectUpstream(t)
	registry := NewConnectionRegistry()

	manualSel := newManualTestSelector(9, "roundrobin",
		[]*models.Proxy{{ID: 0, Address: mockAddr, Protocol: "http", Status: "active"}},
		models.RoutingModeManual, intPtr(0))
	chain := testChain(manualSel)
	chain.SetConnectionRegistry(registry)

	handler := &UpstreamProxyHandler{
		settings: &models.RotationSettings{Timeout: 5},
		logger:   logger.New("error"),
		registry: registry,
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := context.WithValue(r.Context(), UserChainContextKey, chain)
		handler.HandleConnectRequest(w, r.WithContext(ctx))
	}))
	defer srv.Close()

	client, err := net.Dial("tcp", strings.TrimPrefix(srv.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	client.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := client.Write([]byte("CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n")); err != nil {
		t.Fatalf("write CONNECT: %v", err)
	}
	resp := make([]byte, 0, 128)
	buf := make([]byte, 1)
	for !strings.Contains(string(resp), "\r\n\r\n") {
		n, err := client.Read(buf)
		if err != nil {
			t.Fatalf("read CONNECT response: %v (got %q)", err, resp)
		}
		resp = append(resp, buf[:n]...)
	}
	if !strings.Contains(string(resp), "200") {
		t.Fatalf("CONNECT response = %q, want 200", resp)
	}
	if registry.Count(9) != 1 {
		t.Fatalf("registry pool 9 count = %d, want 1 while tunnel is open", registry.Count(9))
	}

	if _, err := client.Write([]byte("ping")); err != nil {
		t.Fatalf("tunnel write: %v", err)
	}
	echo := make([]byte, 4)
	if _, err := io.ReadFull(client, echo); err != nil {
		t.Fatalf("tunnel read echo: %v", err)
	}
	if string(echo) != "ping" {
		t.Fatalf("tunnel echo = %q, want ping", echo)
	}

	if n := registry.TerminateScope(9); n != 1 {
		t.Fatalf("terminated = %d, want 1", n)
	}
	if _, err := client.Read(make([]byte, 1)); err == nil {
		t.Fatal("expected tunnel to be closed after TerminateScope")
	}
}

type fakeGlobalSelector struct{ p *models.Proxy }

func (f fakeGlobalSelector) Select(_ context.Context) (*models.Proxy, error) { return f.p, nil }
func (f fakeGlobalSelector) Refresh(_ context.Context) error                 { return nil }

// An authenticated user with no pools resolves to an empty chain; the
// handler must fall through to the global selector (whole-inventory
// rotation) instead of failing every request through the empty chain.
func TestHandlerEmptyChainFallsBackToGlobal(t *testing.T) {
	addr, _ := startMockUpstream(t, "global")
	// ID 0 keeps the handler's post-response recording (proxyID > 0)
	// out of this test, which has no tracker/DB.
	globalProxy := &models.Proxy{ID: 0, Address: addr, Protocol: "http", Status: "active"}
	handler := &UpstreamProxyHandler{
		selector: fakeGlobalSelector{p: globalProxy},
		settings: &models.RotationSettings{Timeout: 5},
		logger:   logger.New("error"),
	}

	emptyChain := testChain() // no selectors: user with no pools
	if emptyChain.HasSelectors() {
		t.Fatal("empty chain must report no selectors")
	}
	req := proxyRequest(t)
	ctx := context.WithValue(req.Context(), UserChainContextKey, emptyChain)
	rec := httptest.NewRecorder()
	handler.HandleHTTPRequest(rec, req.WithContext(ctx))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "upstream-global") {
		t.Fatalf("empty-chain request: code=%d body=%q, want global selector upstream", rec.Code, rec.Body.String())
	}
}

func TestConnectionRegistryScopedTermination(t *testing.T) {
	registry := NewConnectionRegistry()

	a1, a2 := net.Pipe()
	b1, b2 := net.Pipe()
	defer b2.Close()
	registry.Register(1, 11, a1)
	registry.Register(1, 12, a2)
	registry.Register(2, 21, b1)

	if registry.Count(1) != 2 || registry.Count(2) != 1 {
		t.Fatalf("counts = %d/%d, want 2/1", registry.Count(1), registry.Count(2))
	}

	if n := registry.TerminateScope(1); n != 2 {
		t.Fatalf("terminated pool 1 = %d, want 2", n)
	}
	if registry.Count(1) != 0 || registry.Count(2) != 1 {
		t.Fatalf("counts after terminate = %d/%d, want 0/1 (other scope untouched)", registry.Count(1), registry.Count(2))
	}

	// Pool 2's connection is still usable.
	done := make(chan struct{})
	go func() {
		b1.Write([]byte("x"))
		close(done)
	}()
	buf := make([]byte, 1)
	b2.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := b2.Read(buf); err != nil {
		t.Fatalf("pool 2 connection should survive pool 1 termination: %v", err)
	}
	<-done

	// Unregister is idempotent, terminating an empty scope is a no-op.
	registry.Unregister(b1)
	registry.Unregister(b1)
	if n := registry.TerminateScope(99); n != 0 {
		t.Fatalf("terminating unknown scope = %d, want 0", n)
	}
	_ = a1.Close()
	_ = a2.Close()
}
