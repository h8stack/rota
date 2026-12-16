package proxy

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/alpkeskin/rota/core/internal/models"
	"github.com/alpkeskin/rota/core/internal/repository"
	"github.com/alpkeskin/rota/core/pkg/logger"
)

// ProbeOptions lets callers override the target URL or pass pre-loaded
// settings (used by HealthChecker's settings cache) and choose how the
// result is persisted.
type ProbeOptions struct {
	Settings  *models.HealthCheckSettings
	TargetURL string
	Timeout   time.Duration
	Immediate bool
}

// ProxyProbe is the single proxy health probe: it builds the per-check
// transport with the configured TLS policy, sends the check request,
// classifies the result, and persists it through UsageTracker.
type ProxyProbe struct {
	settingsRepo *repository.SettingsRepository
	tracker      *UsageTracker
	logger       *logger.Logger
}

// NewProxyProbe builds a probe over the settings repository and tracker.
func NewProxyProbe(settingsRepo *repository.SettingsRepository, tracker *UsageTracker, log *logger.Logger) *ProxyProbe {
	return &ProxyProbe{settingsRepo: settingsRepo, tracker: tracker, logger: log}
}

// Probe tests one proxy. When opts.Settings is nil the health-check
// settings are loaded from the repository. An explicit TargetURL overrides
// the settings URL (pool health checks use the pool's URL). Results are
// persisted asynchronously: periodic checks use consecutive-failure
// accounting, while Immediate applies the result to status right away.
func (p *ProxyProbe) Probe(ctx context.Context, proxy *models.Proxy, opts ProbeOptions) (*models.ProxyTestResult, error) {
	settings := opts.Settings
	if settings == nil {
		if p.settingsRepo == nil {
			return nil, fmt.Errorf("failed to load settings: no settings repository")
		}
		all, err := p.settingsRepo.GetAll(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to load settings: %w", err)
		}
		settings = &all.HealthCheck
	}

	targetURL := opts.TargetURL
	if targetURL == "" {
		targetURL = settings.URL
	}

	startTime := time.Now()
	result := &models.ProxyTestResult{
		ID:       proxy.ID,
		Address:  proxy.Address,
		TestedAt: startTime,
	}
	persist := func(success bool, errMsg string, duration int) {
		p.persistResult(proxy.ID, success, errMsg, duration, opts.Immediate)
	}

	transport, err := CreateProxyTransport(proxy)
	if err != nil {
		result.Status = "failed"
		errMsg := fmt.Sprintf("failed to create transport: %v", err)
		result.Error = &errMsg
		persist(false, errMsg, int(time.Since(startTime).Milliseconds()))
		return result, nil
	}
	// Per-check transports are single-use; close their idle connections when
	// done so they don't linger ~90s each run (AUD-41).
	defer transport.CloseIdleConnections()

	// StrictTLS (default false) keeps the legacy permissive behavior; when
	// enabled, real certificate validation catches proxies that intercept TLS
	// with expired/invalid certs but would otherwise pass the health check.
	if transport.TLSClientConfig == nil {
		transport.TLSClientConfig = &tls.Config{}
	}
	// Go's defaults: minimum TLS 1.2, tracking future Go releases. The shared
	// transport pins TLS 1.0 for legacy proxies, so reset it here.
	transport.TLSClientConfig.MinVersion = 0
	transport.TLSClientConfig.MaxVersion = 0
	transport.TLSClientConfig.CipherSuites = nil

	if settings.StrictTLS {
		transport.TLSClientConfig.InsecureSkipVerify = false
		transport.TLSClientConfig.VerifyPeerCertificate = nil
	} else {
		transport.TLSClientConfig.InsecureSkipVerify = true
		// This callback allows us to accept even unparseable certificates
		transport.TLSClientConfig.VerifyPeerCertificate = func(rawCerts [][]byte, verifiedChains [][]*x509.Certificate) error {
			// Always return nil to accept any certificate, even malformed ones
			return nil
		}
	}

	timeout := time.Duration(settings.Timeout) * time.Second
	if opts.Timeout > 0 {
		timeout = opts.Timeout
	}
	client := &http.Client{
		Transport: transport,
		Timeout:   timeout,
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		result.Status = "failed"
		errMsg := fmt.Sprintf("failed to create request: %v", err)
		result.Error = &errMsg
		persist(false, errMsg, int(time.Since(startTime).Milliseconds()))
		return result, nil
	}

	for _, header := range settings.Headers {
		parts := strings.SplitN(header, ":", 2)
		if len(parts) == 2 {
			key := strings.TrimSpace(parts[0])
			value := strings.TrimSpace(parts[1])
			req.Header.Set(key, value)
		}
	}

	resp, err := client.Do(req)
	duration := int(time.Since(startTime).Milliseconds())
	if err != nil {
		result.Status = "failed"
		errMsg := err.Error()
		// Make TLS errors more user-friendly
		if strings.Contains(errMsg, "x509:") || strings.Contains(errMsg, "tls:") {
			if settings.StrictTLS {
				errMsg = fmt.Sprintf("TLS/SSL error: %s", err.Error())
			} else {
				errMsg = fmt.Sprintf("TLS/SSL error: %s (Note: Certificate verification is disabled, but proxy may have issues)", err.Error())
			}
		} else if strings.Contains(errMsg, "timeout") {
			errMsg = fmt.Sprintf("Connection timeout after %ds", settings.Timeout)
		} else if strings.Contains(errMsg, "connection refused") {
			errMsg = "Connection refused - proxy may be offline"
		}
		result.Error = &errMsg
		persist(false, errMsg, duration)
		return result, nil
	}
	defer resp.Body.Close()

	if resp.StatusCode != settings.Status {
		result.Status = "failed"
		errMsg := fmt.Sprintf("unexpected status code: got %d, expected %d", resp.StatusCode, settings.Status)
		result.Error = &errMsg
		persist(false, errMsg, duration)
		return result, nil
	}

	result.Status = "active"
	result.ResponseTime = &duration
	persist(true, "", duration)
	return result, nil
}

// persistResult records a check result asynchronously with a detached,
// bounded context so a slow or dead database never blocks the check result.
func (p *ProxyProbe) persistResult(proxyID int, success bool, errMsg string, duration int, immediate bool) {
	if p.tracker == nil {
		return
	}
	go func() {
		recordCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		var err error
		if immediate {
			err = p.tracker.RecordManualTestResult(recordCtx, proxyID, success, errMsg)
		} else {
			err = p.tracker.RecordHealthCheck(recordCtx, proxyID, success, duration, errMsg)
		}
		if err != nil && p.logger != nil {
			p.logger.Error("failed to persist proxy check result",
				"proxy_id", proxyID,
				"success", success,
				"immediate", immediate,
				"error", err,
			)
		}
	}()
}
