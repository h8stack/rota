package models

// Routing modes for a proxy pool. A pool is either in automatic mode
// (its rotation_method strategy picks an upstream per request, exactly as
// before this feature existed) or manual mode (one pinned upstream,
// changed only by explicit operator action through the API/dashboard).
const (
	RoutingModeAutomatic = "automatic"
	RoutingModeManual    = "manual"
)

// ManualRoutingState is the persisted manual-routing state of a pool,
// returned by the routing endpoints. ActiveProxy carries no credentials
// (PoolProxy never serialises username/password).
type ManualRoutingState struct {
	PoolID                int        `json:"pool_id"`
	RoutingMode           string     `json:"routing_mode"`
	AutomaticMethod       string     `json:"automatic_method"`
	ManualActiveProxyID   *int       `json:"manual_active_proxy_id,omitempty"`
	ManualForceDisconnect bool       `json:"manual_force_disconnect"`
	ActiveProxy           *PoolProxy `json:"active_proxy,omitempty"`
	// ActiveAvailable means the pinned proxy is currently a pool member
	// with a routable status (active/idle).
	ActiveAvailable bool `json:"active_available"`
}

// SetRoutingModeRequest is the payload for PUT /pools/{id}/routing/mode.
type SetRoutingModeRequest struct {
	Mode            string `json:"mode" validate:"required,oneof=automatic manual"`
	ForceDisconnect *bool  `json:"force_disconnect,omitempty"`
}

// ManualSwitchRequest is the payload for next/previous/select/disconnect
// routing operations. ProxyID is only used by select.
type ManualSwitchRequest struct {
	ProxyID         *int  `json:"proxy_id,omitempty"`
	ForceDisconnect *bool `json:"force_disconnect,omitempty"`
}

// ManualRoutingResponse wraps a routing state with the outcome of an
// operation.
type ManualRoutingResponse struct {
	ManualRoutingState
	TerminatedConnections int `json:"terminated_connections"`
}
