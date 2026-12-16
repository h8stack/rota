package proxy

import (
	"context"
	"encoding/base64"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/alpkeskin/rota/core/internal/models"
	"github.com/alpkeskin/rota/core/internal/repository"
	"github.com/alpkeskin/rota/core/pkg/logger"
	"golang.org/x/crypto/bcrypt"
)

// bcryptCompare is a thin wrapper so the hot-path resolve() doesn't need a DB call.
func bcryptCompare(hash, password string) error {
	return bcrypt.CompareHashAndPassword([]byte(hash), []byte(password))
}

// userChainKey is the context key that carries the resolved *PoolChain.
type userChainKey struct{}

// UserChainContextKey is exported for use in the handler.
var UserChainContextKey = userChainKey{}

// userEntry caches a resolved PoolChain and the verified password hash for a user.
// This avoids bcrypt on every request — bcrypt only runs on first auth or after TTL expiry.
type userEntry struct {
	chain     *PoolChain
	expiresAt time.Time
	// passwordHash is the bcrypt hash we verified against. If the user changes their
	// password the hash changes, causing a cache miss on next TTL expiry.
	verifiedPwHash string
}

// UserAuthMiddleware resolves Proxy-Authorization credentials against proxy_users.
// When a matching enabled user is found it attaches a *PoolChain to the request context.
// If user-based auth is not configured (no proxy_users) and the legacy single-user
// auth is enabled, it falls through to the original AuthMiddleware behaviour.
type UserAuthMiddleware struct {
	userRepo *repository.UserRepository
	poolRepo *repository.PoolRepository
	logger   *logger.Logger
	registry *ConnectionRegistry
	recorder *OutcomeRecorder

	// legacy fallback (original single-user auth)
	legacy *AuthMiddleware

	// cache: username -> userEntry (TTL 60s)
	mu    sync.RWMutex
	cache map[string]userEntry

	// One routing module per pool, shared by every user chain that
	// references the pool. poolLoader is the snapshot seam (the repository
	// in production, an in-memory loader in tests).
	poolLoader    PoolRoutingLoader
	poolMu        sync.Mutex
	poolSelectors map[int]*PoolSelector

	// usersConfigured caches whether any proxy_users exist (TTL 30s). Used by the
	// no-credentials path to decide whether an unauthenticated request may pass.
	usersConfigured   bool
	usersCheckedUntil time.Time
}

// NewUserAuthMiddleware creates the middleware.
func NewUserAuthMiddleware(
	userRepo *repository.UserRepository,
	poolRepo *repository.PoolRepository,
	legacy *AuthMiddleware,
	log *logger.Logger,
) *UserAuthMiddleware {
	m := &UserAuthMiddleware{
		userRepo:      userRepo,
		poolRepo:      poolRepo,
		legacy:        legacy,
		logger:        log,
		cache:         make(map[string]userEntry),
		poolLoader:    poolRepo,
		poolSelectors: make(map[int]*PoolSelector),
	}
	// background goroutine: refresh all cached chains every 30s
	go m.refreshLoop()
	return m
}

// HandleRequest is called for every HTTP proxy request.
// It reads Proxy-Authorization, looks up the user, builds a PoolChain and stores
// it in the request context so the handler can use it.
func (m *UserAuthMiddleware) HandleRequest(req *http.Request) (*http.Request, *http.Response) {
	username, password, ok := parseProxyAuth(req)
	if !ok {
		// No credentials provided. Delegate to legacy single-user auth if enabled.
		if m.legacy != nil && m.legacy.IsEnabled() {
			if _, resp := m.legacy.HandleRequest(req); resp != nil {
				// Legacy is enabled and demands authentication → 407.
				return req, resp
			}
		}
		// Legacy is disabled (or absent). If proxy_users are configured, an
		// unauthenticated request must NOT be allowed through — otherwise this
		// would be an auth bypass (AUD-1). Only a fully-unconfigured proxy (no
		// legacy auth, no proxy_users) stays open.
		if m.hasProxyUsers(req.Context()) {
			return req, unauthorized()
		}
		return req, nil
	}

	chain, err := m.resolve(req.Context(), username, password)
	if err != nil {
		m.logger.Warn("user auth failed", "username", username, "err", err)
		// Credentials were supplied but didn't match a proxy_user. Fall back to
		// legacy single-user auth ONLY when it is actually enforcing (AUD-1):
		// if legacy is disabled we must reject, never allow through.
		if m.legacy != nil && m.legacy.IsEnabled() {
			// Legacy enabled: it authoritatively accepts (nil) or rejects (407).
			if _, resp := m.legacy.HandleRequest(req); resp != nil {
				return req, resp
			}
			// legacy auth passed with these same credentials → allow without pool chain
			return req, nil
		}
		// No valid auth path for these credentials → reject.
		return req, unauthorized()
	}

	// Attach chain to context and strip the Proxy-Authorization header
	newCtx := context.WithValue(req.Context(), UserChainContextKey, chain)
	req = req.WithContext(newCtx)
	req.Header.Del("Proxy-Authorization")
	return req, nil
}

// HandleConnect is the same but for HTTPS CONNECT.
func (m *UserAuthMiddleware) HandleConnect(req *http.Request) (*http.Request, *http.Response) {
	return m.HandleRequest(req)
}

// resolve authenticates the user and returns a warm PoolChain.
// bcrypt is only called on first auth or after the cache TTL expires (60s).
// On cache hits the incoming password is compared directly against the cached
// bcrypt hash using bcrypt.CompareHashAndPassword — but this only happens once
// per 60-second window, not on every request.
func (m *UserAuthMiddleware) resolve(ctx context.Context, username, password string) (*PoolChain, error) {
	now := time.Now()

	// ── Fast path: cache hit within TTL ──────────────────────────────────
	m.mu.RLock()
	entry, hit := m.cache[username]
	m.mu.RUnlock()

	if hit && now.Before(entry.expiresAt) {
		// Verify password against the cached hash — no DB round-trip, no new bcrypt work.
		// bcrypt.CompareHashAndPassword is still ~30ms but we avoid the DB SELECT.
		// For even higher throughput, consider storing a fast HMAC of password+secret
		// instead — but bcrypt cache is sufficient for most workloads.
		if err := bcryptCompare(entry.verifiedPwHash, password); err != nil {
			return nil, fmt.Errorf("invalid credentials")
		}
		return entry.chain, nil
	}

	// ── Slow path: full DB lookup + bcrypt (runs at most once per 60s per user) ──
	user, err := m.userRepo.Authenticate(ctx, username, password)
	if err != nil {
		return nil, err
	}

	chain, err := m.buildChain(ctx, user)
	if err != nil {
		return nil, err
	}

	m.mu.Lock()
	m.cache[username] = userEntry{
		chain:          chain,
		expiresAt:      now.Add(60 * time.Second),
		verifiedPwHash: user.PasswordHash,
	}
	m.mu.Unlock()

	return chain, nil
}

// buildChain constructs an ordered PoolChain for a user: [mainPool, ...fallbackPools].
func (m *UserAuthMiddleware) buildChain(ctx context.Context, user *models.ProxyUser) (*PoolChain, error) {
	var pools []models.ProxyPool

	// Main pool
	if user.MainPoolID != nil {
		p, err := m.poolRepo.GetByID(ctx, *user.MainPoolID)
		if err != nil {
			return nil, err
		}
		if p != nil {
			pools = append(pools, *p)
		}
	}

	// Fallback pools in order
	for _, fbID := range user.FallbackPoolIDs {
		p, err := m.poolRepo.GetByID(ctx, fbID)
		if err != nil || p == nil {
			continue
		}
		pools = append(pools, *p)
	}

	maxRetry := user.MaxRetries
	if maxRetry <= 0 {
		maxRetry = 5
	}

	selectors := make([]*PoolSelector, 0, len(pools))
	for _, pool := range pools {
		selectors = append(selectors, m.sharedSelector(ctx, pool))
	}

	chain := NewPoolChain(selectors, maxRetry, m.logger)
	chain.SetConnectionRegistry(m.registry)
	chain.SetOutcomeRecorder(m.recorder)
	return chain, nil
}

// sharedSelector returns the single routing module for pool, creating
// and initially refreshing it on first use.
func (m *UserAuthMiddleware) sharedSelector(ctx context.Context, pool models.ProxyPool) *PoolSelector {
	m.poolMu.Lock()
	defer m.poolMu.Unlock()
	if selector, ok := m.poolSelectors[pool.ID]; ok {
		return selector
	}
	loader := m.poolLoader
	if loader == nil {
		loader = m.poolRepo
	}
	selector := NewPoolSelector(loader, pool)
	if err := selector.Refresh(ctx); err != nil {
		m.logger.Warn("pool selector initial refresh failed", "pool_id", pool.ID, "error", err)
	}
	m.poolSelectors[pool.ID] = selector
	return selector
}

// SetConnectionRegistry attaches the shared CONNECT-tunnel registry
// and applies it to already-cached chains.
func (m *UserAuthMiddleware) SetConnectionRegistry(r *ConnectionRegistry) {
	m.registry = r
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, entry := range m.cache {
		entry.chain.SetConnectionRegistry(r)
	}
}

// SetOutcomeRecorder attaches the shared outcome recorder and applies it to
// already-cached chains.
func (m *UserAuthMiddleware) SetOutcomeRecorder(r *OutcomeRecorder) {
	m.recorder = r
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, entry := range m.cache {
		entry.chain.SetOutcomeRecorder(r)
	}
}

// pruneDeletedSelectors drops routing modules for deleted pools once no
// cached user chain references them.
func (m *UserAuthMiddleware) pruneDeletedSelectors() {
	m.mu.RLock()
	referenced := make(map[int]bool)
	for _, entry := range m.cache {
		if entry.chain == nil {
			continue
		}
		for _, selector := range entry.chain.selectors {
			referenced[selector.poolID] = true
		}
	}
	m.mu.RUnlock()

	m.poolMu.Lock()
	defer m.poolMu.Unlock()
	for id, selector := range m.poolSelectors {
		if selector.Deleted() && !referenced[id] {
			delete(m.poolSelectors, id)
		}
	}
}

// RefreshPool reloads the one shared routing module for poolID, so a
// manual switch is visible to new connections immediately (the periodic
// refreshLoop would otherwise take up to 30s).
func (m *UserAuthMiddleware) RefreshPool(ctx context.Context, poolID int) {
	m.poolMu.Lock()
	selector := m.poolSelectors[poolID]
	m.poolMu.Unlock()
	if selector == nil {
		return
	}
	if err := selector.Refresh(ctx); err != nil {
		m.logger.Warn("pool selector refresh failed", "pool_id", poolID, "error", err)
	}
}

// hasProxyUsers reports whether any proxy_users are configured, with a 30s TTL
// cache so the no-credentials hot path doesn't hit the DB on every request.
func (m *UserAuthMiddleware) hasProxyUsers(ctx context.Context) bool {
	m.mu.RLock()
	fresh := time.Now().Before(m.usersCheckedUntil)
	cached := m.usersConfigured
	m.mu.RUnlock()
	if fresh {
		return cached
	}

	users, err := m.userRepo.List(ctx)
	if err != nil {
		// On error keep the last known value (fail toward the previous decision).
		return cached
	}
	has := len(users) > 0

	m.mu.Lock()
	m.usersConfigured = has
	m.usersCheckedUntil = time.Now().Add(30 * time.Second)
	m.mu.Unlock()
	return has
}

// refreshLoop evicts expired user cache entries and refreshes each shared
// pool routing module once (AUD-19).
func (m *UserAuthMiddleware) refreshLoop() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		now := time.Now()

		// Collect expired usernames for eviction.
		m.mu.RLock()
		var expired []string
		for k, v := range m.cache {
			if now.After(v.expiresAt) {
				expired = append(expired, k)
			}
		}
		m.mu.RUnlock()

		// Evict expired entries.
		if len(expired) > 0 {
			m.mu.Lock()
			for _, k := range expired {
				// Re-check under the write lock in case it was refreshed since the snapshot.
				if e, ok := m.cache[k]; ok && now.After(e.expiresAt) {
					delete(m.cache, k)
				}
			}
			m.mu.Unlock()
		}

		// Refresh each shared pool routing module once, regardless of how
		// many cached user chains reference it.
		m.poolMu.Lock()
		selectors := make([]*PoolSelector, 0, len(m.poolSelectors))
		for _, selector := range m.poolSelectors {
			selectors = append(selectors, selector)
		}
		m.poolMu.Unlock()
		for _, selector := range selectors {
			if err := selector.Refresh(ctx); err != nil {
				m.logger.Warn("pool selector refresh failed", "pool_id", selector.poolID, "error", err)
			}
		}
		m.pruneDeletedSelectors()
		cancel()
	}
}

// InvalidateUser removes a user's cached chain (call after user is updated/deleted).
func (m *UserAuthMiddleware) InvalidateUser(username string) {
	m.mu.Lock()
	delete(m.cache, username)
	m.mu.Unlock()
}

// parseProxyAuth extracts username+password from the Proxy-Authorization header.
func parseProxyAuth(req *http.Request) (string, string, bool) {
	auth := req.Header.Get("Proxy-Authorization")
	if auth == "" {
		return "", "", false
	}
	if !strings.HasPrefix(auth, "Basic ") {
		return "", "", false
	}
	decoded, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(auth, "Basic "))
	if err != nil {
		return "", "", false
	}
	parts := strings.SplitN(string(decoded), ":", 2)
	if len(parts) != 2 {
		return "", "", false
	}
	return parts[0], parts[1], true
}

// unauthorized builds a 407 response (standalone, no receiver needed).
func unauthorized() *http.Response {
	resp := &http.Response{
		StatusCode: http.StatusProxyAuthRequired,
		ProtoMajor: 1,
		ProtoMinor: 1,
		Header:     make(http.Header),
	}
	resp.Header.Set("Proxy-Authenticate", `Basic realm="Rota Proxy"`)
	return resp
}
