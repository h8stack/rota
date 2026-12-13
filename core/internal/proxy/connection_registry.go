package proxy

import (
	"net"
	"sync"
)

// ConnectionRegistry tracks live upstream connections established for
// CONNECT tunnels, keyed by routing scope (pool id; 0 = the global
// unauthenticated path). It exists so a manual proxy switch can
// optionally terminate the tunnels pinned to the previous upstream of
// one pool — clients then reconnect through the newly selected proxy —
// without touching tunnels belonging to other pools/users.
//
// Only CONNECT tunnels are tracked: an HTTP request selects its
// upstream per request, so the next request on a kept-alive client
// connection already uses the new upstream. In-flight HTTP requests
// are short-lived and are never interrupted.
type ConnectionRegistry struct {
	mu      sync.Mutex
	byConn  map[net.Conn]connEntry
	byScope map[int]map[net.Conn]struct{}
}

type connEntry struct {
	poolID  int
	proxyID int
	// conns holds every socket whose shutdown ends the tunnel: the
	// upstream conn plus the hijacked client conn (see handler). Both
	// directions of the splice copy poll one of these fds, so both
	// must be shut down to unwind it.
	conns map[net.Conn]struct{}
}

// NewConnectionRegistry creates an empty registry.
func NewConnectionRegistry() *ConnectionRegistry {
	return &ConnectionRegistry{
		byConn:  make(map[net.Conn]connEntry),
		byScope: make(map[int]map[net.Conn]struct{}),
	}
}

// Register records a tunnel under a routing scope, keyed by its
// upstream conn. Extra peer conns (the hijacked client conn) are
// stored with the entry so termination can shut down both ends.
func (r *ConnectionRegistry) Register(poolID, proxyID int, conn net.Conn, peers ...net.Conn) {
	if r == nil || conn == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if old, ok := r.byConn[conn]; ok {
		if old.poolID != poolID {
			r.removeLocked(conn, old.poolID)
		} else {
			for _, p := range peers {
				if p != nil {
					old.conns[p] = struct{}{}
				}
			}
			r.byConn[conn] = old
			return
		}
	}
	entry := connEntry{poolID: poolID, proxyID: proxyID, conns: map[net.Conn]struct{}{conn: {}}}
	for _, p := range peers {
		if p != nil {
			entry.conns[p] = struct{}{}
		}
	}
	r.byConn[conn] = entry
	scope := r.byScope[poolID]
	if scope == nil {
		scope = make(map[net.Conn]struct{})
		r.byScope[poolID] = scope
	}
	scope[conn] = struct{}{}
}

// Unregister drops a connection from the registry (called when its
// tunnel ends). Unknown connections are ignored.
func (r *ConnectionRegistry) Unregister(conn net.Conn) {
	if r == nil || conn == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if entry, ok := r.byConn[conn]; ok {
		r.removeLocked(conn, entry.poolID)
	}
}

func (r *ConnectionRegistry) removeLocked(conn net.Conn, poolID int) {
	delete(r.byConn, conn)
	if scope := r.byScope[poolID]; scope != nil {
		delete(scope, conn)
		if len(scope) == 0 {
			delete(r.byScope, poolID)
		}
	}
}

// TerminateScope closes every tracked upstream connection in one
// routing scope and returns how many were terminated. Shutting down
// the upstream side ends the tunnel copy in the handler, which then
// closes the client side. Connections in other scopes are untouched.
func (r *ConnectionRegistry) TerminateScope(poolID int) int {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	primaries := make([]net.Conn, 0, len(r.byScope[poolID]))
	seen := make(map[net.Conn]struct{})
	var conns []net.Conn
	for conn := range r.byScope[poolID] {
		primaries = append(primaries, conn)
		if entry, ok := r.byConn[conn]; ok {
			for c := range entry.conns {
				if _, dup := seen[c]; !dup {
					seen[c] = struct{}{}
					conns = append(conns, c)
				}
			}
		}
	}
	for _, conn := range primaries {
		r.removeLocked(conn, poolID)
	}
	r.mu.Unlock()

	for _, conn := range conns {
		// Shutdown before Close, on BOTH tunnel ends: CONNECT tunnels
		// are copied with splice(2) inside SyscallConn callbacks, and
		// a plain Close from another goroutine blocks in poll.FD.Close
		// waiting for the callback's fd reference — which itself only
		// exits when its socket is shut down (each direction polls a
		// different fd). Shutdown wakes both splice polls
		// (POLLHUP/EOF) so the callbacks unwind; Close then runs in
		// the background so termination (an API request) never blocks
		// on a tunnel goroutine finishing.
		if tc, ok := conn.(*net.TCPConn); ok {
			_ = tc.CloseRead()
			_ = tc.CloseWrite()
		}
		go func(c net.Conn) { _ = c.Close() }(conn)
	}
	return len(primaries)
}

// Count reports how many connections are currently tracked in a scope.
func (r *ConnectionRegistry) Count(poolID int) int {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.byScope[poolID])
}
