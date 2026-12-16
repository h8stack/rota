package proxy

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/alpkeskin/rota/core/internal/models"
	"github.com/alpkeskin/rota/core/pkg/logger"
)

type recordingSink struct {
	ch chan RequestRecord
}

func newRecordingSink() *recordingSink {
	return &recordingSink{ch: make(chan RequestRecord, 16)}
}

func (s *recordingSink) RecordRequest(_ context.Context, record RequestRecord) error {
	s.ch <- record
	return nil
}

func waitRecord(t *testing.T, sink *recordingSink) RequestRecord {
	t.Helper()
	select {
	case rec := <-sink.ch:
		return rec
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for request record")
		return RequestRecord{}
	}
}

type scriptedSelector struct {
	mu      sync.Mutex
	proxies []*models.Proxy
	calls   int
}

func (s *scriptedSelector) Select(context.Context) (*models.Proxy, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.calls >= len(s.proxies) {
		return nil, errors.New("no proxies available")
	}
	p := s.proxies[s.calls]
	s.calls++
	return p, nil
}

func (s *scriptedSelector) Refresh(context.Context) error { return nil }

func (s *scriptedSelector) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func TestGlobalUnifiedRoutingFallbackRecordsBothAttempts(t *testing.T) {
	goodAddr, _ := startMockUpstream(t, "good")
	badAddr := closedPort(t)
	badProxy := &models.Proxy{ID: 101, Address: badAddr, Protocol: "http", Status: "active"}
	goodProxy := &models.Proxy{ID: 102, Address: goodAddr, Protocol: "http", Status: "active"}
	selector := &scriptedSelector{proxies: []*models.Proxy{badProxy, goodProxy}}
	sink := newRecordingSink()
	log := logger.New("error")
	handler := &UpstreamProxyHandler{
		selector: selector,
		settings: &models.RotationSettings{
			Fallback:           true,
			FallbackMaxRetries: 2,
			Retries:            1,
			Timeout:            5,
			FollowRedirect:     true,
		},
		logger:   log,
		recorder: NewOutcomeRecorder(sink, logger.New("error")),
	}

	rec := httptest.NewRecorder()
	handler.HandleHTTPRequest(rec, proxyRequest(t))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %q, want 200", rec.Code, rec.Body.String())
	}
	if selector.callCount() != 2 {
		t.Fatalf("selector calls = %d, want 2", selector.callCount())
	}

	records := map[int]RequestRecord{}
	for i := 0; i < 2; i++ {
		r := waitRecord(t, sink)
		records[r.ProxyID] = r
	}
	failed := records[101]
	if failed.Success || failed.ResponseTime != 0 || failed.ErrorMessage == "" || failed.ProxyAddress != badAddr {
		t.Fatalf("failed attempt recorded wrong: %+v", failed)
	}
	succeeded := records[102]
	if !succeeded.Success || succeeded.StatusCode != 200 || succeeded.ProxyAddress != goodAddr {
		t.Fatalf("successful attempt recorded wrong: %+v", succeeded)
	}
}

func TestGlobalUnifiedRoutingRespectsFallbackDisabled(t *testing.T) {
	goodAddr, _ := startMockUpstream(t, "good")
	badAddr := closedPort(t)
	badProxy := &models.Proxy{ID: 201, Address: badAddr, Protocol: "http", Status: "active"}
	goodProxy := &models.Proxy{ID: 202, Address: goodAddr, Protocol: "http", Status: "active"}
	selector := &scriptedSelector{proxies: []*models.Proxy{badProxy, goodProxy}}
	sink := newRecordingSink()
	handler := &UpstreamProxyHandler{
		selector: selector,
		settings: &models.RotationSettings{
			Fallback: false,
			Timeout:  5,
		},
		logger:   logger.New("error"),
		recorder: NewOutcomeRecorder(sink, logger.New("error")),
	}

	rec := httptest.NewRecorder()
	handler.HandleHTTPRequest(rec, proxyRequest(t))
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502 when fallback is disabled", rec.Code)
	}
	if selector.callCount() != 1 {
		t.Fatalf("selector calls = %d, want 1 when fallback is disabled", selector.callCount())
	}
	rec2 := waitRecord(t, sink)
	if rec2.ProxyID != 201 || rec2.Success {
		t.Fatalf("record = %+v, want failed attempt for proxy 201", rec2)
	}
}

func TestPoolChainRecordsFailedAndSuccessfulAttempts(t *testing.T) {
	goodAddr, _ := startMockUpstream(t, "good")
	badAddr := closedPort(t)
	badProxy := &models.Proxy{ID: 301, Address: badAddr, Protocol: "http", Status: "active"}
	goodProxy := &models.Proxy{ID: 302, Address: goodAddr, Protocol: "http", Status: "active"}
	sel := newManualTestSelector(7, "roundrobin", []*models.Proxy{badProxy, goodProxy}, models.RoutingModeAutomatic, nil)
	chain := testChain(sel)
	sink := newRecordingSink()
	chain.SetOutcomeRecorder(NewOutcomeRecorder(sink, logger.New("error")))

	resp, proxy, err := chain.SendWithRetry(proxyRequest(t), context.Background(), &models.RotationSettings{Timeout: 5, FollowRedirect: true}, logger.New("error"))
	if err != nil {
		t.Fatalf("SendWithRetry: %v", err)
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	if proxy == nil || proxy.ID != 302 {
		t.Fatalf("proxy = %v, want 302", proxy)
	}

	records := map[int]RequestRecord{}
	for i := 0; i < 2; i++ {
		r := waitRecord(t, sink)
		records[r.ProxyID] = r
	}
	if r := records[301]; r.Success || r.ErrorMessage == "" {
		t.Fatalf("failed pool attempt not recorded correctly: %+v", r)
	}
	if r := records[302]; !r.Success || r.ProxyAddress != goodAddr {
		t.Fatalf("successful pool attempt not recorded correctly: %+v", r)
	}
}

func TestOutcomeRecorderRules(t *testing.T) {
	sink := newRecordingSink()
	recorder := NewOutcomeRecorder(sink, logger.New("error"))
	proxy := &models.Proxy{ID: 5, Address: "proxy.example:8080"}
	req, err := http.NewRequest(http.MethodPost, "http://target.test/path", nil)
	if err != nil {
		t.Fatal(err)
	}
	ts := time.Now()

	recorder.HTTPAttempt(proxy, req, &http.Response{StatusCode: http.StatusCreated}, nil, 25*time.Millisecond, ts)
	rec := waitRecord(t, sink)
	if !rec.Success || rec.StatusCode != 201 || rec.ResponseTime != 25 || rec.ProxyAddress != proxy.Address || rec.Method != "POST" || rec.RequestedURL != "http://target.test/path" {
		t.Fatalf("success HTTP record wrong: %+v", rec)
	}

	recorder.HTTPAttempt(proxy, req, nil, errors.New("boom"), 2*time.Second, ts)
	rec = waitRecord(t, sink)
	if rec.Success || rec.ResponseTime != 0 || rec.ErrorMessage != "boom" {
		t.Fatalf("failure HTTP record wrong: %+v", rec)
	}

	recorder.TunnelAttempt(proxy, "example.com:443", errors.New("dial failed"), time.Second, ts)
	rec = waitRecord(t, sink)
	if rec.Success || rec.ResponseTime != 0 || rec.StatusCode != 0 || rec.Method != "CONNECT" || rec.RequestedURL != "CONNECT://example.com:443" || rec.ErrorMessage != "dial failed" {
		t.Fatalf("failed CONNECT record wrong: %+v", rec)
	}

	recorder.TunnelClosed(proxy, "example.com:443", nil, 15*time.Millisecond, ts)
	rec = waitRecord(t, sink)
	if !rec.Success || rec.ResponseTime != 15 || rec.StatusCode != 200 || rec.Method != "CONNECT" {
		t.Fatalf("closed CONNECT record wrong: %+v", rec)
	}

	recorder.TunnelClosed(proxy, "example.com:443", errors.New("copy failed"), 15*time.Millisecond, ts)
	rec = waitRecord(t, sink)
	if rec.Success || rec.ResponseTime != 0 || rec.ErrorMessage != "copy failed" {
		t.Fatalf("failed tunnel record wrong: %+v", rec)
	}

	// Proxy ID 0 is a test/global sentinel and never recorded.
	recorder.HTTPAttempt(&models.Proxy{ID: 0, Address: "x:1"}, req, &http.Response{StatusCode: 200}, nil, time.Millisecond, ts)
	select {
	case rec := <-sink.ch:
		t.Fatalf("unexpected record for proxy id 0: %+v", rec)
	case <-time.After(50 * time.Millisecond):
	}
}
