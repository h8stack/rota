package proxy

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/alpkeskin/rota/core/internal/models"
	"github.com/alpkeskin/rota/core/internal/repository"
	"github.com/alpkeskin/rota/core/pkg/logger"
	"github.com/gammazero/workerpool"
)

// HealthChecker manages proxy health checking
type HealthChecker struct {
	proxyRepo    *repository.ProxyRepository
	settingsRepo *repository.SettingsRepository
	tracker      *UsageTracker
	logger       *logger.Logger
	probe        *ProxyProbe
	// settingsMu guards settings, which CheckAllProxies rewrites while worker
	// goroutines / CheckProxy read it — periodic and API-triggered checks can
	// otherwise race (AUD-8).
	settingsMu sync.RWMutex
	settings   *models.HealthCheckSettings
}

// getSettings returns the cached health-check settings under the read lock.
func (h *HealthChecker) getSettings() *models.HealthCheckSettings {
	h.settingsMu.RLock()
	defer h.settingsMu.RUnlock()
	return h.settings
}

// setSettings atomically swaps the cached health-check settings (AUD-8).
func (h *HealthChecker) setSettings(settings *models.HealthCheckSettings) {
	h.settingsMu.Lock()
	defer h.settingsMu.Unlock()
	h.settings = settings
}

// NewHealthChecker creates a new health checker
func NewHealthChecker(
	proxyRepo *repository.ProxyRepository,
	settingsRepo *repository.SettingsRepository,
	tracker *UsageTracker,
	log *logger.Logger,
) *HealthChecker {
	return &HealthChecker{
		proxyRepo:    proxyRepo,
		settingsRepo: settingsRepo,
		tracker:      tracker,
		logger:       log,
		probe:        NewProxyProbe(settingsRepo, tracker, log),
	}
}

// CheckProxy tests a single proxy. When immediate is true (user-initiated
// manual test) the result is applied to the proxy status right away; when
// false (periodic/background) the consecutive-failure accounting applies.
func (h *HealthChecker) CheckProxy(ctx context.Context, proxy *models.Proxy, immediate bool) (*models.ProxyTestResult, error) {
	// Load settings if not cached (guarded — AUD-8).
	settings := h.getSettings()
	if settings == nil {
		all, err := h.settingsRepo.GetAll(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to load settings: %w", err)
		}
		settings = &all.HealthCheck
		h.setSettings(settings)
	}

	probe := h.probe
	if probe == nil {
		probe = NewProxyProbe(h.settingsRepo, h.tracker, h.logger)
	}
	return probe.Probe(ctx, proxy, ProbeOptions{
		Settings:  settings,
		Immediate: immediate,
	})
}

// CheckAllProxies tests all proxies concurrently with periodic
// (non-immediate) status accounting.
func (h *HealthChecker) CheckAllProxies(ctx context.Context) ([]models.ProxyTestResult, error) {
	return h.CheckAllProxiesWithProgress(ctx, nil, false)
}

// CheckAllProxiesWithProgress tests all proxies concurrently, calling
// onProgress(checked, active, failed) after each proxy is checked (nil-safe).
// immediate=true applies each result to the proxy status right away
// (user-initiated); false keeps the consecutive-failure accounting.
func (h *HealthChecker) CheckAllProxiesWithProgress(
	ctx context.Context,
	onProgress func(checked, active, failed int),
	immediate bool,
) ([]models.ProxyTestResult, error) {
	// Load settings and cache them under the lock (AUD-8).
	all, err := h.settingsRepo.GetAll(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to load settings: %w", err)
	}
	settings := &all.HealthCheck
	h.setSettings(settings)

	// Get all proxies (including failed ones for re-testing)
	query := `
		SELECT
			id, address, protocol, username, password, status,
			requests, successful_requests, failed_requests,
			avg_response_time, last_check, last_error, created_at, updated_at
		FROM proxies
		ORDER BY address
	`

	rows, err := h.proxyRepo.GetDB().Pool.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("failed to get proxies: %w", err)
	}
	defer rows.Close()

	proxies := make([]*models.Proxy, 0)
	for rows.Next() {
		var p models.Proxy
		err := rows.Scan(
			&p.ID, &p.Address, &p.Protocol, &p.Username, &p.Password, &p.Status,
			&p.Requests, &p.SuccessfulRequests, &p.FailedRequests,
			&p.AvgResponseTime, &p.LastCheck, &p.LastError, &p.CreatedAt, &p.UpdatedAt,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to scan proxy: %w", err)
		}
		proxies = append(proxies, &p)
	}

	if len(proxies) == 0 {
		return []models.ProxyTestResult{}, nil
	}

	h.logger.Info("starting health check", "proxy_count", len(proxies), "workers", settings.Workers)

	// Create worker pool
	wp := workerpool.New(settings.Workers)
	results := make([]models.ProxyTestResult, len(proxies))
	var checked, active, failed atomic.Int64

	// Submit jobs
	for i, proxy := range proxies {
		idx := i
		p := proxy
		wp.Submit(func() {
			result, err := h.CheckProxy(ctx, p, immediate)
			if err != nil {
				h.logger.Error("health check error",
					"proxy_id", p.ID,
					"proxy_address", p.Address,
					"error", err,
				)
				results[idx] = models.ProxyTestResult{
					ID:       p.ID,
					Address:  p.Address,
					Status:   "failed",
					TestedAt: time.Now(),
				}
				errMsg := err.Error()
				results[idx].Error = &errMsg
				failed.Add(1)
			} else {
				results[idx] = *result
				if result.Status == "active" {
					active.Add(1)
				} else {
					failed.Add(1)
				}
			}
			checked.Add(1)
			if onProgress != nil {
				onProgress(int(checked.Load()), int(active.Load()), int(failed.Load()))
			}
		})
	}

	// Wait for all jobs to complete
	wp.StopWait()

	h.logger.Info("health check completed", "proxy_count", len(proxies))

	return results, nil
}

// StartPeriodicHealthCheck starts a background health check routine
func (h *HealthChecker) StartPeriodicHealthCheck(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	h.logger.Info("starting periodic health check", "interval", interval)

	for {
		select {
		case <-ticker.C:
			h.logger.Info("running periodic health check")
			_, err := h.CheckAllProxies(ctx)
			if err != nil {
				h.logger.Error("periodic health check failed", "error", err)
			}
		case <-ctx.Done():
			h.logger.Info("stopping periodic health check")
			return
		}
	}
}
