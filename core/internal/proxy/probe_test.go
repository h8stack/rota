package proxy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/alpkeskin/rota/core/internal/models"
	"github.com/alpkeskin/rota/core/pkg/logger"
)

func TestProxyProbeUsesTargetOverrideHeadersAndSettingsStatus(t *testing.T) {
	var gotPath, gotHeader string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotHeader = r.Header.Get("X-Probe")
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	probe := NewProxyProbe(nil, nil, logger.New("error"))
	proxy := &models.Proxy{
		ID:       1,
		Address:  strings.TrimPrefix(srv.URL, "http://"),
		Protocol: "http",
	}
	settings := &models.HealthCheckSettings{
		Timeout: 2,
		URL:     "http://default.invalid/ignored",
		Status:  http.StatusNoContent,
		Headers: []string{"X-Probe: 1"},
	}
	result, err := probe.Probe(context.Background(), proxy, ProbeOptions{
		Settings:  settings,
		TargetURL: "http://override.test/health",
	})
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if result.Status != "active" || result.ResponseTime == nil {
		t.Fatalf("result = %+v, want active with response time", result)
	}
	if gotPath != "/health" || gotHeader != "1" {
		t.Fatalf("probe hit path=%q header=%q, want /health and 1", gotPath, gotHeader)
	}
}

func TestProxyProbeClassifiesStatusMismatchAndDialFailure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	probe := NewProxyProbe(nil, nil, logger.New("error"))
	settings := &models.HealthCheckSettings{Timeout: 2, URL: "http://target.test", Status: http.StatusOK}
	proxy := &models.Proxy{ID: 2, Address: strings.TrimPrefix(srv.URL, "http://"), Protocol: "http"}
	result, err := probe.Probe(context.Background(), proxy, ProbeOptions{Settings: settings})
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if result.Status != "failed" || result.Error == nil || !strings.Contains(*result.Error, "unexpected status code") {
		t.Fatalf("status mismatch result = %+v, want failed with status error", result)
	}

	dead := &models.Proxy{ID: 3, Address: closedPort(t), Protocol: "http"}
	result, err = probe.Probe(context.Background(), dead, ProbeOptions{Settings: settings})
	if err != nil {
		t.Fatalf("Probe dead: %v", err)
	}
	if result.Status != "failed" || result.Error == nil {
		t.Fatalf("dead proxy result = %+v, want failed with error", result)
	}
}
