package proxy

import (
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/alpkeskin/rota/core/internal/models"
	"github.com/alpkeskin/rota/core/pkg/logger"
	"github.com/google/uuid"
)

// UpstreamProxyHandler handles requests with upstream proxy rotation.
type UpstreamProxyHandler struct {
	// mu guards selector and settings, which are hot-swapped by
	// Server.ReloadSettings while request goroutines read them (AUD-9).
	mu       sync.RWMutex
	selector ProxySelector
	settings *models.RotationSettings
	logger   *logger.Logger
	registry *ConnectionRegistry
	recorder *OutcomeRecorder
}

// SetConnectionRegistry attaches the shared CONNECT-tunnel registry.
func (h *UpstreamProxyHandler) SetConnectionRegistry(r *ConnectionRegistry) {
	h.registry = r
}

// Recorder returns the handler's outcome recorder so the per-user routing
// path can share the same recording seam.
func (h *UpstreamProxyHandler) Recorder() *OutcomeRecorder {
	return h.recorder
}

// getSettings returns the current rotation settings under the read lock.
func (h *UpstreamProxyHandler) getSettings() *models.RotationSettings {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.settings
}

// setSettings atomically swaps the rotation settings (AUD-9).
func (h *UpstreamProxyHandler) setSettings(settings *models.RotationSettings) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.settings = settings
}

// getSelector returns the current proxy selector under the read lock.
func (h *UpstreamProxyHandler) getSelector() ProxySelector {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.selector
}

// setSelector atomically swaps the proxy selector (AUD-9).
func (h *UpstreamProxyHandler) setSelector(selector ProxySelector) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.selector = selector
}

// NewUpstreamProxyHandler creates a new upstream proxy handler.
func NewUpstreamProxyHandler(
	selector ProxySelector,
	tracker *UsageTracker,
	settings *models.RotationSettings,
	log *logger.Logger,
) *UpstreamProxyHandler {
	var recorder *OutcomeRecorder
	if tracker != nil {
		recorder = NewOutcomeRecorder(tracker, log)
	}
	return &UpstreamProxyHandler{
		selector: selector,
		settings: settings,
		logger:   log,
		recorder: recorder,
	}
}

// HandleHTTPRequest handles HTTP requests (non-CONNECT) with upstream proxy rotation.
// It writes the proxied response directly to w.
func (h *UpstreamProxyHandler) HandleHTTPRequest(w http.ResponseWriter, r *http.Request) {
	startTime := time.Now()
	requestID := uuid.New().String()

	h.logger.Debug("handling proxy request",
		"source", "proxy",
		"request_id", requestID,
		"method", r.Method,
		"url", r.URL.String(),
	)

	// Remove hop-by-hop headers.
	h.removeHopByHopHeaders(r)

	reqCtx := r.Context()
	var resp *http.Response
	var err error
	settings := h.getSettings()

	// Pool-aware path: an authenticated user with pools attached by
	// UserAuthMiddleware uses the chain. An empty chain (user with no pools)
	// falls through to global rotation, matching the Users page promise.
	if chain, ok := reqCtx.Value(UserChainContextKey).(*PoolChain); ok && chain.HasSelectors() {
		resp, _, err = chain.SendWithRetry(r, reqCtx, settings, h.logger)
	} else {
		resp, _, err = h.sendWithRetry(r, reqCtx)
	}
	duration := int(time.Since(startTime).Milliseconds())

	if err != nil {
		h.logger.Error("proxy request failed",
			"source", "proxy",
			"request_id", requestID,
			"error", err,
			"duration_ms", duration,
		)
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}

	h.logger.Debug("proxy request completed",
		"source", "proxy",
		"request_id", requestID,
		"status", resp.StatusCode,
		"duration_ms", duration,
	)

	copyResponse(w, resp)
}

// HandleConnectRequest handles HTTPS CONNECT requests.
// It hijacks the client connection, establishes an upstream tunnel,
// and copies data bidirectionally using splice(2) on Linux.
func (h *UpstreamProxyHandler) HandleConnectRequest(w http.ResponseWriter, r *http.Request) {
	startTime := time.Now()
	host := r.Host

	h.logger.Debug("handling CONNECT request",
		"source", "proxy",
		"host", host,
	)

	reqCtx := r.Context()
	var upstreamConn net.Conn
	var upstreamProxy *models.Proxy
	var poolID int
	var err error
	settings := h.getSettings()

	if chain, ok := reqCtx.Value(UserChainContextKey).(*PoolChain); ok && chain.HasSelectors() {
		upstreamConn, upstreamProxy, poolID, err = chain.ConnectWithRetry(host, reqCtx, settings, h.logger)
	} else {
		upstreamConn, upstreamProxy, err = h.connectThroughProxy(host, reqCtx)
	}

	if err != nil {
		h.logger.Error("CONNECT upstream failed",
			"source", "proxy",
			"host", host,
			"error", err,
		)
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer upstreamConn.Close()

	// Hijack the client connection from the HTTP server.
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		h.logger.Error("ResponseWriter does not support Hijack")
		http.Error(w, "hijack not supported", http.StatusInternalServerError)
		return
	}

	clientConn, clientBuf, err := hijacker.Hijack()
	if err != nil {
		h.logger.Error("hijack failed", "error", err)
		return
	}
	defer clientConn.Close()

	proxyID := 0
	if upstreamProxy != nil {
		proxyID = upstreamProxy.ID
	}
	if h.registry != nil {
		// Register BOTH ends: force-disconnect must shut down the
		// client fd as well as the upstream fd to unwind the splice
		// copy (each direction polls a different fd). Scope is the
		// supplying pool (0 for the global path).
		h.registry.Register(poolID, proxyID, upstreamConn, clientConn)
		defer h.registry.Unregister(upstreamConn)
	}

	// Send 200 Connection Established to the client.
	if _, err := clientConn.Write([]byte("HTTP/1.1 200 Connection Established\r\n\r\n")); err != nil {
		h.logger.Error("failed to write CONNECT response", "error", err)
		return
	}

	// Drain any buffered data the HTTP server read ahead.
	if clientBuf != nil && clientBuf.Reader.Buffered() > 0 {
		buffered := make([]byte, clientBuf.Reader.Buffered())
		if _, err := io.ReadFull(clientBuf.Reader, buffered); err == nil {
			upstreamConn.Write(buffered) //nolint:errcheck
		}
	}

	// Measure time-to-establish before the (long-lived) tunnel copy.
	establishedIn := time.Since(startTime)

	// Bidirectional copy — uses splice(2) on Linux for zero-copy. This blocks
	// until either direction closes or errors.
	copyErr := BidirectionalCopy(clientConn, upstreamConn)

	// Record the CONNECT outcome based on the copy result: a tunnel that fails
	// immediately must not be logged as a success (AUD-37). A healthy tunnel
	// eventually returns nil (EOF) and is recorded as success.
	if h.recorder != nil && upstreamProxy != nil {
		h.recorder.TunnelClosed(upstreamProxy, host, copyErr, establishedIn, startTime)
	}
}

// hopHeaders are hop-by-hop headers that must not be forwarded from the
// upstream response to the client (RFC 7230 §6.1). Keys are in canonical
// http.Header form to match resp.Header's canonicalization.
var hopHeaders = map[string]struct{}{
	"Connection":          {},
	"Proxy-Connection":    {},
	"Keep-Alive":          {},
	"Proxy-Authenticate":  {},
	"Proxy-Authorization": {},
	"Te":                  {}, // canonical form of "TE"
	"Trailer":             {},
	"Transfer-Encoding":   {},
	"Upgrade":             {},
}

// copyResponse writes an *http.Response to an http.ResponseWriter.
func copyResponse(w http.ResponseWriter, resp *http.Response) {
	if resp == nil {
		http.Error(w, "empty upstream response", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	// Copy headers, stripping hop-by-hop headers so they don't leak from the
	// upstream to the client (AUD-39).
	for k, vv := range resp.Header {
		if _, hop := hopHeaders[k]; hop {
			continue
		}
		for _, v := range vv {
			w.Header().Add(k, v)
		}
	}

	w.WriteHeader(resp.StatusCode)

	// Use pooled buffer for the body copy
	buf := bufPool.Get().([]byte)
	defer bufPool.Put(buf)
	io.CopyBuffer(w, resp.Body, buf) //nolint:errcheck
}

// sendWithRetry forwards an HTTP request through the global selector using
// the shared upstream router.
func (h *UpstreamProxyHandler) sendWithRetry(req *http.Request, ctx context.Context) (*http.Response, *models.Proxy, error) {
	source := &globalRouteSource{selector: h.getSelector()}
	router := newUpstreamRouter(source, globalRoutingPolicy(h.getSettings()), h.logger, h.recorder)
	return router.SendHTTP(req, ctx)
}

// connectThroughProxy establishes a connection through global rotation using
// the shared upstream router.
func (h *UpstreamProxyHandler) connectThroughProxy(host string, ctx context.Context) (net.Conn, *models.Proxy, error) {
	source := &globalRouteSource{selector: h.getSelector()}
	router := newUpstreamRouter(source, globalRoutingPolicy(h.getSettings()), h.logger, h.recorder)
	conn, proxy, _, err := router.Connect(host, ctx)
	return conn, proxy, err
}

// removeHopByHopHeaders removes hop-by-hop headers that shouldn't be proxied.
func (h *UpstreamProxyHandler) removeHopByHopHeaders(req *http.Request) {
	// Headers named by the Connection header are hop-by-hop too, so read
	// them before deleting the standard set (including Connection itself).
	for _, field := range req.Header.Values("Connection") {
		for _, token := range strings.Split(field, ",") {
			if token = strings.TrimSpace(token); token != "" {
				req.Header.Del(token)
			}
		}
	}
	for k := range hopHeaders {
		req.Header.Del(k)
	}
}
