package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"

	"github.com/alpkeskin/rota/core/internal/models"
	"github.com/alpkeskin/rota/core/internal/repository"
	"github.com/alpkeskin/rota/core/pkg/logger"
	"github.com/go-chi/chi/v5"
)

// ManualRoutingNotifier pushes a committed routing change into the
// proxy engine: it refreshes the pool's selectors in live chains and,
// when force is set, terminates the pool's existing CONNECT tunnels.
// It returns the number of terminated connections. Wired by the API
// server to the proxy server (same pattern as SettingsHandler's
// onUpdate hook); nil-safe — without it the change still applies via
// the periodic selector refresh (≤30s).
type ManualRoutingNotifier func(ctx context.Context, poolID int, refresh bool, forceDisconnect bool) (terminated int)

// ManualRoutingHandler handles per-pool automatic/manual routing
// endpoints. All routes sit under the JWT-protected /api/v1 group in
// server.go, like every other management endpoint.
type ManualRoutingHandler struct {
	poolRepo *repository.PoolRepository
	logger   *logger.Logger
	notify   ManualRoutingNotifier
}

// NewManualRoutingHandler creates a handler.
func NewManualRoutingHandler(poolRepo *repository.PoolRepository, log *logger.Logger) *ManualRoutingHandler {
	return &ManualRoutingHandler{poolRepo: poolRepo, logger: log}
}

// SetNotifier wires the proxy-engine push hook.
func (h *ManualRoutingHandler) SetNotifier(n ManualRoutingNotifier) {
	h.notify = n
}

func (h *ManualRoutingHandler) poolID(w http.ResponseWriter, r *http.Request) (int, bool) {
	id, err := strconv.Atoi(chi.URLParam(r, "id"))
	if err != nil {
		http.Error(w, `{"error":"invalid id"}`, http.StatusBadRequest)
		return 0, false
	}
	return id, true
}

// writeRoutingError maps repository routing errors to HTTP statuses.
func (h *ManualRoutingHandler) writeRoutingError(w http.ResponseWriter, err error, action string) {
	switch {
	case errors.Is(err, repository.ErrPoolNotFound):
		http.Error(w, `{"error":"pool not found"}`, http.StatusNotFound)
	case errors.Is(err, repository.ErrManualEmptyPool):
		http.Error(w, `{"error":"pool has no proxies to switch to"}`, http.StatusConflict)
	case errors.Is(err, repository.ErrProxyNotInPool):
		http.Error(w, `{"error":"proxy is not a member of this pool"}`, http.StatusBadRequest)
	case errors.Is(err, repository.ErrInvalidRoutingMode):
		http.Error(w, `{"error":"mode must be automatic or manual"}`, http.StatusBadRequest)
	default:
		h.logger.Error("manual routing "+action+" failed", "error", err)
		http.Error(w, `{"error":"failed to `+action+`"}`, http.StatusInternalServerError)
	}
}

// respond writes the routing state, first pushing it to the proxy
// engine (selector refresh, then optional tunnel termination).
func (h *ManualRoutingHandler) respond(w http.ResponseWriter, r *http.Request, state *models.ManualRoutingState, forceDisconnect bool) {
	terminated := 0
	if h.notify != nil {
		terminated = h.notify(r.Context(), state.PoolID, true, forceDisconnect)
	}
	writeJSON(w, http.StatusOK, models.ManualRoutingResponse{
		ManualRoutingState:    *state,
		TerminatedConnections: terminated,
	})
}

func decodeSwitchRequest(w http.ResponseWriter, r *http.Request) (models.ManualSwitchRequest, bool) {
	var req models.ManualSwitchRequest
	if r.ContentLength == 0 {
		return req, true
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		if errors.Is(err, io.EOF) {
			// Chunked request with an empty body (ContentLength == -1).
			return req, true
		}
		http.Error(w, `{"error":"invalid request body"}`, http.StatusBadRequest)
		return req, false
	}
	return req, true
}

func resolveForce(state *models.ManualRoutingState, override *bool) bool {
	if override != nil {
		return *override
	}
	return state.ManualForceDisconnect
}

// GetRouting returns the pool's current routing mode and pinned proxy.
//
//	@Summary		Get pool routing state
//	@Description	Current automatic/manual routing mode and pinned upstream for a pool
//	@Tags			pools
//	@Produce		json
//	@Param			id	path		int	true	"Pool ID"
//	@Success		200	{object}	models.ManualRoutingState
//	@Failure		404	{object}	models.ErrorResponse
//	@Router			/pools/{id}/routing [get]
func (h *ManualRoutingHandler) GetRouting(w http.ResponseWriter, r *http.Request) {
	poolID, ok := h.poolID(w, r)
	if !ok {
		return
	}
	state, err := h.poolRepo.GetRoutingState(r.Context(), poolID)
	if err != nil {
		h.writeRoutingError(w, err, "get routing state")
		return
	}
	writeJSON(w, http.StatusOK, state)
}

// SetMode switches a pool between automatic and manual routing.
//
//	@Summary		Set pool routing mode
//	@Description	Set routing mode to automatic or manual. Switching to manual pins the current (or first) pool proxy. force_disconnect, when present, persists the pool's force-disconnect default and is applied to this switch.
//	@Tags			pools
//	@Accept			json
//	@Produce		json
//	@Param			id		path		int						true	"Pool ID"
//	@Param			body	body		models.SetRoutingModeRequest	true	"Routing mode"
//	@Success		200		{object}	models.ManualRoutingResponse
//	@Failure		400		{object}	models.ErrorResponse
//	@Failure		404		{object}	models.ErrorResponse
//	@Router			/pools/{id}/routing/mode [put]
func (h *ManualRoutingHandler) SetMode(w http.ResponseWriter, r *http.Request) {
	poolID, ok := h.poolID(w, r)
	if !ok {
		return
	}
	var req models.SetRoutingModeRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, `{"error":"invalid request body"}`, http.StatusBadRequest)
		return
	}
	// Force-disconnect applies to an actual mode change, not to a
	// same-mode call that only persists the setting (the dashboard
	// toggle). Disconnect-only termination is POST .../disconnect.
	// prevMode is read under the same row lock as the update, so
	// concurrent mode flips cannot misclassify the change.
	state, prevMode, err := h.poolRepo.SetRoutingMode(r.Context(), poolID, req.Mode, req.ForceDisconnect)
	if err != nil {
		h.writeRoutingError(w, err, "set routing mode")
		return
	}
	modeChanged := prevMode != state.RoutingMode
	h.respond(w, r, state, modeChanged && resolveForce(state, req.ForceDisconnect))
}

func (h *ManualRoutingHandler) switchManual(w http.ResponseWriter, r *http.Request, op string) {
	poolID, ok := h.poolID(w, r)
	if !ok {
		return
	}
	req, ok := decodeSwitchRequest(w, r)
	if !ok {
		return
	}
	if op == repository.ManualOpSelect && (req.ProxyID == nil || *req.ProxyID <= 0) {
		http.Error(w, `{"error":"proxy_id is required"}`, http.StatusBadRequest)
		return
	}
	state, err := h.poolRepo.SwitchManual(r.Context(), poolID, op, req.ProxyID)
	if err != nil {
		h.writeRoutingError(w, err, "switch manual proxy")
		return
	}
	h.respond(w, r, state, resolveForce(state, req.ForceDisconnect))
}

// NextProxy switches the pinned upstream to the next pool proxy
// (circular, ordered by proxy id) and enables manual mode.
//
//	@Summary		Switch to next manual proxy
//	@Tags			pools
//	@Accept			json
//	@Produce		json
//	@Param			id		path		int					true	"Pool ID"
//	@Param			body	body		models.ManualSwitchRequest	false	"Optional force_disconnect override"
//	@Success		200	{object}	models.ManualRoutingResponse
//	@Failure		400	{object}	models.ErrorResponse
//	@Failure		404	{object}	models.ErrorResponse
//	@Failure		409	{object}	models.ErrorResponse
//	@Router			/pools/{id}/routing/next [post]
func (h *ManualRoutingHandler) NextProxy(w http.ResponseWriter, r *http.Request) {
	h.switchManual(w, r, repository.ManualOpNext)
}

// PrevProxy switches the pinned upstream to the previous pool proxy
// (circular, ordered by proxy id) and enables manual mode.
//
//	@Summary		Switch to previous manual proxy
//	@Tags			pools
//	@Accept			json
//	@Produce		json
//	@Param			id		path		int					true	"Pool ID"
//	@Param			body	body		models.ManualSwitchRequest	false	"Optional force_disconnect override"
//	@Success		200	{object}	models.ManualRoutingResponse
//	@Failure		400	{object}	models.ErrorResponse
//	@Failure		404	{object}	models.ErrorResponse
//	@Failure		409	{object}	models.ErrorResponse
//	@Router			/pools/{id}/routing/previous [post]
func (h *ManualRoutingHandler) PrevProxy(w http.ResponseWriter, r *http.Request) {
	h.switchManual(w, r, repository.ManualOpPrevious)
}

// SelectProxy pins a specific pool proxy as the manual upstream.
//
//	@Summary		Select a specific manual proxy
//	@Tags			pools
//	@Accept			json
//	@Produce		json
//	@Param			id		path		int					true	"Pool ID"
//	@Param			body	body		models.ManualSwitchRequest	true	"proxy_id to pin"
//	@Success		200	{object}	models.ManualRoutingResponse
//	@Failure		400	{object}	models.ErrorResponse
//	@Failure		404	{object}	models.ErrorResponse
//	@Failure		409	{object}	models.ErrorResponse
//	@Router			/pools/{id}/routing/select [post]
func (h *ManualRoutingHandler) SelectProxy(w http.ResponseWriter, r *http.Request) {
	h.switchManual(w, r, repository.ManualOpSelect)
}

// Disconnect terminates the pool's existing CONNECT tunnels without
// changing the pinned upstream.
//
//	@Summary		Terminate a pool's existing connections
//	@Tags			pools
//	@Produce		json
//	@Param			id	path		int	true	"Pool ID"
//	@Success		200	{object}	models.ManualRoutingResponse
//	@Failure		404	{object}	models.ErrorResponse
//	@Router			/pools/{id}/routing/disconnect [post]
func (h *ManualRoutingHandler) Disconnect(w http.ResponseWriter, r *http.Request) {
	poolID, ok := h.poolID(w, r)
	if !ok {
		return
	}
	state, err := h.poolRepo.GetRoutingState(r.Context(), poolID)
	if err != nil {
		h.writeRoutingError(w, err, "get routing state")
		return
	}
	terminated := 0
	if h.notify != nil {
		terminated = h.notify(r.Context(), poolID, false, true)
	}
	writeJSON(w, http.StatusOK, models.ManualRoutingResponse{
		ManualRoutingState:    *state,
		TerminatedConnections: terminated,
	})
}
