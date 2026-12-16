package services

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/alpkeskin/rota/core/internal/models"
	"github.com/alpkeskin/rota/core/internal/proxy"
	"github.com/alpkeskin/rota/core/internal/repository"
	"github.com/alpkeskin/rota/core/pkg/logger"
	"github.com/gammazero/workerpool"
)

// PoolService manages proxy pools: auto-sync by geo and health checks.
type PoolService struct {
	poolRepo  *repository.PoolRepository
	proxyRepo *repository.ProxyRepository
	logger    *logger.Logger

	probe *proxy.ProxyProbe

	mu          sync.Mutex
	lastCronRun map[int]time.Time // pool_id -> last scheduled health-check run
}

// NewPoolService creates a new PoolService
func NewPoolService(
	poolRepo *repository.PoolRepository,
	proxyRepo *repository.ProxyRepository,
	probe *proxy.ProxyProbe,
	log *logger.Logger,
) *PoolService {
	return &PoolService{
		poolRepo:    poolRepo,
		proxyRepo:   proxyRepo,
		logger:      log,
		probe:       probe,
		lastCronRun: make(map[int]time.Time),
	}
}

// Start launches background cron-like goroutine for pool health checks and auto-sync
func (ps *PoolService) Start(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(1 * time.Minute)
		defer ticker.Stop()
		ps.logger.Info("pool service started")
		for {
			select {
			case <-ticker.C:
				ps.runScheduledHealthChecks(ctx)
				ps.runAutoSync(ctx)
			case <-ctx.Done():
				ps.logger.Info("pool service stopped")
				return
			}
		}
	}()
}

// runScheduledHealthChecks fires health checks for pools whose cron is due
func (ps *PoolService) runScheduledHealthChecks(ctx context.Context) {
	pools, err := ps.poolRepo.GetAllEnabledWithHC(ctx)
	if err != nil {
		ps.logger.Error("failed to load pools for scheduled health check", "error", err)
		return
	}
	for _, pool := range pools {
		if ps.cronDue(pool.ID, pool.HealthCheckCron) {
			poolCopy := pool
			go func(p models.ProxyPool) {
				if _, err := ps.HealthCheckPool(ctx, p.ID, p.HealthCheckURL, 20); err != nil {
					ps.logger.Error("scheduled pool health check failed", "pool_id", p.ID, "error", err)
				}
			}(poolCopy)
		}
	}
}

// runAutoSync re-builds membership of auto_sync pools from geo/isp/tag filters
func (ps *PoolService) runAutoSync(ctx context.Context) {
	pools, err := ps.poolRepo.List(ctx)
	if err != nil {
		return
	}
	for _, pool := range pools {
		if pool.AutoSync && pool.Enabled && pool.SyncMode != "manual" {
			poolCopy := pool
			total, newIDs, err := ps.poolRepo.SyncPoolByFilters(ctx, poolCopy)
			if err != nil {
				ps.logger.Warn("auto-sync pool failed", "pool_id", poolCopy.ID, "error", err)
				continue
			}
			// If new proxies joined the pool during this sync, test them
			// immediately instead of waiting up to ~30min for the next scheduled
			// pool health check. Without this, a newly-bought proxy that lands
			// in a pool stays 'idle' for half an hour.
			if len(newIDs) > 0 {
				ps.logger.Info("auto-sync added new proxies to pool",
					"pool_id", poolCopy.ID, "added", len(newIDs), "total", total)
				newCopy := append([]int(nil), newIDs...)
				go func(p models.ProxyPool, ids []int) {
					hcCtx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
					defer cancel()
					if err := ps.checkProxiesByIDs(hcCtx, p.HealthCheckURL, ids, 20); err != nil {
						ps.logger.Warn("auto-HC on new pool members failed",
							"pool_id", p.ID, "error", err)
					}
				}(poolCopy, newCopy)
			}
		}
	}
}

// SyncPool re-builds the membership of a single pool from all its filters (geo+isp+tag).
// Returns total pool size after sync. Newly-added members get an immediate
// scoped health check in the background so they're not left as `idle` when
// the user expands the pool (e.g. adds a new country filter).
func (ps *PoolService) SyncPool(ctx context.Context, poolID int) (int, error) {
	pool, err := ps.poolRepo.GetByID(ctx, poolID)
	if err != nil || pool == nil {
		return 0, fmt.Errorf("pool not found")
	}
	total, newIDs, err := ps.poolRepo.SyncPoolByFilters(ctx, *pool)
	if err != nil {
		return total, err
	}
	if len(newIDs) > 0 {
		ps.logger.Info("manual sync added new proxies to pool",
			"pool_id", poolID, "added", len(newIDs), "total", total)
		newCopy := append([]int(nil), newIDs...)
		go func(p models.ProxyPool, ids []int) {
			hcCtx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cancel()
			if err := ps.checkProxiesByIDs(hcCtx, p.HealthCheckURL, ids, 20); err != nil {
				ps.logger.Warn("auto-HC on new pool members failed (manual sync)",
					"pool_id", p.ID, "error", err)
			}
		}(*pool, newCopy)
	}
	return total, nil
}

// checkProxiesByIDs runs a health check on the specified proxy IDs only.
// Used by auto-sync to test newly-added pool members immediately instead of
// waiting for the next scheduled */30 cron tick.
func (ps *PoolService) checkProxiesByIDs(ctx context.Context, checkURL string, proxyIDs []int, workers int) error {
	if len(proxyIDs) == 0 {
		return nil
	}
	if workers <= 0 {
		workers = 20
	}
	if checkURL == "" {
		checkURL = "https://api.ipify.org"
	}

	// Load the proxy rows for the given IDs
	rows, err := ps.proxyRepo.GetDB().Pool.Query(ctx, `
		SELECT id, address, protocol, username, password, status
		FROM proxies
		WHERE id = ANY($1::int[])
	`, proxyIDs)
	if err != nil {
		return fmt.Errorf("failed to load proxies by ids: %w", err)
	}
	defer rows.Close()

	var proxies []*models.Proxy
	for rows.Next() {
		var p models.Proxy
		if err := rows.Scan(&p.ID, &p.Address, &p.Protocol, &p.Username, &p.Password, &p.Status); err != nil {
			return err
		}
		proxies = append(proxies, &p)
	}
	if len(proxies) == 0 {
		return nil
	}

	wp := workerpool.New(workers)
	for _, p := range proxies {
		p := p
		wp.Submit(func() {
			ps.checkOneProxy(ctx, p, checkURL)
		})
	}
	wp.StopWait()

	ps.logger.Info("auto-HC on new pool members completed",
		"count", len(proxies), "url", checkURL)
	return nil
}

// HealthCheckPool tests all proxies in a pool against the pool's custom URL
func (ps *PoolService) HealthCheckPool(ctx context.Context, poolID int, checkURL string, workers int) (*models.PoolHealthCheckResult, error) {
	pool, err := ps.poolRepo.GetByID(ctx, poolID)
	if err != nil || pool == nil {
		return nil, fmt.Errorf("pool not found")
	}

	url := checkURL
	if url == "" {
		url = pool.HealthCheckURL
	}
	if workers <= 0 {
		workers = 20
	}

	proxies, err := ps.poolRepo.GetProxies(ctx, poolID)
	if err != nil {
		return nil, fmt.Errorf("failed to get pool proxies: %w", err)
	}

	startedAt := time.Now()
	wp := workerpool.New(workers)
	type resultSlot struct {
		result models.ProxyTestResult
	}
	slots := make([]resultSlot, len(proxies))

	for i, pp := range proxies {
		i := i
		pp := pp
		wp.Submit(func() {
			res := ps.checkOneProxy(ctx, pp.ToProxy(), url)
			slots[i].result = res
		})
	}
	wp.StopWait()

	result := &models.PoolHealthCheckResult{
		PoolID:     poolID,
		PoolName:   pool.Name,
		Checked:    len(proxies),
		StartedAt:  startedAt,
		FinishedAt: time.Now(),
	}
	for _, s := range slots {
		result.Results = append(result.Results, s.result)
		if s.result.Status == "active" {
			result.Active++
		} else {
			result.Failed++
		}
	}

	ps.logger.Info("pool health check done",
		"pool_id", poolID, "checked", result.Checked,
		"active", result.Active, "failed", result.Failed)
	return result, nil
}

// checkOneProxy probes one pool proxy through the shared ProxyProbe.
// The probe owns transport setup, target URL override, status
// classification, TLS policy and result persistence through UsageTracker
// (periodic consecutive-failure accounting).
func (ps *PoolService) checkOneProxy(ctx context.Context, p *models.Proxy, targetURL string) models.ProxyTestResult {
	probe := ps.probe
	if probe == nil {
		probe = proxy.NewProxyProbe(nil, nil, ps.logger)
	}
	result, err := probe.Probe(ctx, p, proxy.ProbeOptions{TargetURL: targetURL})
	if err != nil {
		msg := err.Error()
		return models.ProxyTestResult{
			ID:       p.ID,
			Address:  p.Address,
			Status:   "failed",
			Error:    &msg,
			TestedAt: time.Now(),
		}
	}
	if result == nil {
		msg := "proxy probe returned no result"
		return models.ProxyTestResult{
			ID:       p.ID,
			Address:  p.Address,
			Status:   "failed",
			Error:    &msg,
			TestedAt: time.Now(),
		}
	}
	return *result
}

// HealthCheckPoolWithProgress is like HealthCheckPool but calls progressFn after each proxy finishes.
// progressFn receives (checked_so_far, active_so_far, failed_so_far).
func (ps *PoolService) HealthCheckPoolWithProgress(
	ctx context.Context,
	poolID int,
	checkURL string,
	workers int,
	progressFn func(checked, active, failed int),
) (*models.PoolHealthCheckResult, error) {
	pool, err := ps.poolRepo.GetByID(ctx, poolID)
	if err != nil || pool == nil {
		return nil, fmt.Errorf("pool not found")
	}

	url := checkURL
	if url == "" {
		url = pool.HealthCheckURL
	}
	if workers <= 0 {
		workers = 20
	}

	proxies, err := ps.poolRepo.GetProxies(ctx, poolID)
	if err != nil {
		return nil, fmt.Errorf("failed to get pool proxies: %w", err)
	}

	startedAt := time.Now()
	wp := workerpool.New(workers)
	slots := make([]models.ProxyTestResult, len(proxies))

	var mu sync.Mutex
	checked, active, failed := 0, 0, 0

	for i, pp := range proxies {
		i, pp := i, pp
		wp.Submit(func() {
			res := ps.checkOneProxy(ctx, pp.ToProxy(), url)
			slots[i] = res

			mu.Lock()
			checked++
			if res.Status == "active" {
				active++
			} else {
				failed++
			}
			c, a, f := checked, active, failed
			mu.Unlock()

			if progressFn != nil {
				progressFn(c, a, f)
			}
		})
	}
	wp.StopWait()

	result := &models.PoolHealthCheckResult{
		PoolID:     poolID,
		PoolName:   pool.Name,
		Checked:    len(proxies),
		Active:     active,
		Failed:     failed,
		Results:    slots,
		StartedAt:  startedAt,
		FinishedAt: time.Now(),
	}

	ps.logger.Info("pool health check done",
		"pool_id", poolID, "checked", result.Checked,
		"active", result.Active, "failed", result.Failed,
		"url", url)
	return result, nil
}

// cronInterval parses a "*/N * * * *" (every N minutes) cron expression into a
// duration. Any other / unparseable expression falls back to 30 minutes.
func cronInterval(cron string) time.Duration {
	cron = strings.TrimSpace(cron)
	if strings.HasPrefix(cron, "*/") {
		parts := strings.Fields(cron)
		if len(parts) == 5 {
			var n int
			if _, err := fmt.Sscanf(parts[0][2:], "%d", &n); err == nil && n > 0 {
				return time.Duration(n) * time.Minute
			}
		}
	}
	// Default: every 30 minutes
	return 30 * time.Minute
}

// cronDue reports whether the pool's health-check cron is due to fire, based on
// how long it's been since it last ran. When it returns true it records "now"
// as the pool's last-run time, so a due pool fires at most once per interval
// (instead of repeatedly within the same minute or firing on every tick).
func (ps *PoolService) cronDue(poolID int, cron string) bool {
	interval := cronInterval(cron)
	now := time.Now()

	ps.mu.Lock()
	defer ps.mu.Unlock()
	if last, ok := ps.lastCronRun[poolID]; ok && now.Sub(last) < interval {
		return false
	}
	ps.lastCronRun[poolID] = now
	return true
}
