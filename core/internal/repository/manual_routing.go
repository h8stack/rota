package repository

import (
	"context"
	"errors"
	"fmt"

	"github.com/alpkeskin/rota/core/internal/models"
	"github.com/jackc/pgx/v5"
)

// Manual routing errors. Handlers map these to HTTP statuses.
var (
	ErrPoolNotFound       = errors.New("pool not found")
	ErrManualEmptyPool    = errors.New("pool has no proxies")
	ErrProxyNotInPool     = errors.New("proxy is not a member of the pool")
	ErrInvalidRoutingMode = errors.New("invalid routing mode")
)

// Manual switch operations accepted by SwitchManual.
const (
	ManualOpNext     = "next"
	ManualOpPrevious = "previous"
	ManualOpSelect   = "select"
)

// manualTargetIndex computes the index into ids (ordered proxy ids of
// the pool) that a switch operation lands on. It is pure so the traversal
// rules can be unit-tested without a database:
//
//   - next/previous walk the list circularly;
//   - with no (valid) current selection, next picks the first proxy and
//     previous picks the last;
//   - select lands on the explicitly requested proxy.
//
// ids must be non-empty. activeID may be nil, or point at a proxy that is
// no longer a member — both are treated as "no selection".
func manualTargetIndex(ids []int, activeID *int, op string, targetID *int) (int, error) {
	if len(ids) == 0 {
		return 0, ErrManualEmptyPool
	}

	current := -1
	if activeID != nil {
		for i, id := range ids {
			if id == *activeID {
				current = i
				break
			}
		}
	}

	switch op {
	case ManualOpNext:
		if current < 0 {
			return 0, nil
		}
		return (current + 1) % len(ids), nil
	case ManualOpPrevious:
		if current < 0 {
			return len(ids) - 1, nil
		}
		return (current - 1 + len(ids)) % len(ids), nil
	case ManualOpSelect:
		if targetID == nil {
			return 0, fmt.Errorf("proxy_id is required: %w", ErrProxyNotInPool)
		}
		for i, id := range ids {
			if id == *targetID {
				return i, nil
			}
		}
		return 0, ErrProxyNotInPool
	default:
		return 0, fmt.Errorf("unknown manual switch operation %q", op)
	}
}

// routingRow is the locked proxy_pools routing state read inside a switch
// transaction.
type routingRow struct {
	mode            string
	automaticMethod string
	activeProxyID   *int
	forceDisconnect bool
}

// lockRoutingRow reads the pool's routing columns FOR UPDATE, serialising
// concurrent switches on the same pool. Callers must run it inside a
// transaction.
func (r *PoolRepository) lockRoutingRow(ctx context.Context, tx pgx.Tx, poolID int) (*routingRow, error) {
	var row routingRow
	err := tx.QueryRow(ctx, `
		SELECT COALESCE(routing_mode,'automatic'), rotation_method,
		       manual_active_proxy_id, COALESCE(manual_force_disconnect,false)
		FROM proxy_pools WHERE id = $1 FOR UPDATE`, poolID).Scan(
		&row.mode, &row.automaticMethod, &row.activeProxyID, &row.forceDisconnect)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrPoolNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("lock pool routing state: %w", err)
	}
	return &row, nil
}

// poolMemberIDs returns the pool's member proxy ids in deterministic
// order (the same ORDER BY proxy_id the manual traversal uses).
func poolMemberIDs(ctx context.Context, tx pgx.Tx, poolID int) ([]int, error) {
	rows, err := tx.Query(ctx,
		`SELECT proxy_id FROM pool_proxies WHERE pool_id = $1 ORDER BY proxy_id`, poolID)
	if err != nil {
		return nil, fmt.Errorf("list pool members: %w", err)
	}
	defer rows.Close()
	var ids []int
	for rows.Next() {
		var id int
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan pool member: %w", err)
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// routingStateFromRow builds the API state for an already-locked row,
// resolving the pinned proxy (membership + display fields, no
// credentials) when one is set.
func (r *PoolRepository) routingState(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...interface{}) pgx.Row
}, poolID int, row *routingRow,
) (*models.ManualRoutingState, error) {
	state := &models.ManualRoutingState{
		PoolID:                poolID,
		RoutingMode:           row.mode,
		AutomaticMethod:       row.automaticMethod,
		ManualActiveProxyID:   row.activeProxyID,
		ManualForceDisconnect: row.forceDisconnect,
	}
	if row.activeProxyID == nil {
		return state, nil
	}
	var pp models.PoolProxy
	var succReq, failReq int64
	err := q.QueryRow(ctx, `
		SELECT p.id, p.address, p.protocol, p.status,
		       p.country_code, p.country_name, p.region_name, p.city_name, p.isp,
		       p.requests, p.successful_requests, p.failed_requests,
		       p.avg_response_time, p.last_check, ppm.added_at
		FROM pool_proxies ppm
		JOIN proxies p ON p.id = ppm.proxy_id
		WHERE ppm.pool_id = $1 AND ppm.proxy_id = $2`,
		poolID, *row.activeProxyID).Scan(
		&pp.ProxyID, &pp.Address, &pp.Protocol, &pp.Status,
		&pp.CountryCode, &pp.CountryName, &pp.RegionName, &pp.CityName, &pp.ISP,
		&pp.Requests, &succReq, &failReq,
		&pp.AvgResponseTime, &pp.LastCheck, &pp.AddedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		// Pinned proxy was removed from the pool (or deleted without the
		// FK clearing it, e.g. membership changed): report it as
		// unavailable rather than silently moving to another proxy.
		return state, nil
	}
	if err != nil {
		return nil, fmt.Errorf("load active proxy: %w", err)
	}
	if pp.Requests > 0 {
		pp.SuccessRate = float64(succReq) / float64(pp.Requests) * 100
	}
	state.ActiveProxy = &pp
	state.ActiveAvailable = pp.Status == "active" || pp.Status == "idle"
	return state, nil
}

// GetRoutingState returns the pool's current manual-routing state.
func (r *PoolRepository) GetRoutingState(ctx context.Context, poolID int) (*models.ManualRoutingState, error) {
	var row routingRow
	err := r.db.Pool.QueryRow(ctx, `
		SELECT COALESCE(routing_mode,'automatic'), rotation_method,
		       manual_active_proxy_id, COALESCE(manual_force_disconnect,false)
		FROM proxy_pools WHERE id = $1`, poolID).Scan(
		&row.mode, &row.automaticMethod, &row.activeProxyID, &row.forceDisconnect)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrPoolNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get routing state: %w", err)
	}
	return r.routingState(ctx, r.db.Pool, poolID, &row)
}

// SetRoutingMode switches a pool between automatic and manual routing.
// Switching to manual pins a proxy if none valid is selected yet (the
// first member by id), so enabling manual mode never leaves the pool
// routing nowhere when it has members. An empty pool may be switched to
// manual with no pinned proxy — requests then fail with a clear error
// until the operator selects one. forceDisconnect (when non-nil)
// persists the pool's force-disconnect default.
// It also returns the previous routing mode (read under the same row
// lock) so callers can tell an actual mode change from a same-mode
// update.
func (r *PoolRepository) SetRoutingMode(ctx context.Context, poolID int, mode string, forceDisconnect *bool) (*models.ManualRoutingState, string, error) {
	if mode != models.RoutingModeAutomatic && mode != models.RoutingModeManual {
		return nil, "", ErrInvalidRoutingMode
	}
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return nil, "", fmt.Errorf("begin routing mode tx: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after successful commit

	row, err := r.lockRoutingRow(ctx, tx, poolID)
	if err != nil {
		return nil, "", err
	}
	prevMode := row.mode

	if forceDisconnect != nil {
		row.forceDisconnect = *forceDisconnect
	}

	if mode == models.RoutingModeManual {
		ids, err := poolMemberIDs(ctx, tx, poolID)
		if err != nil {
			return nil, "", err
		}
		valid := false
		if row.activeProxyID != nil {
			for _, id := range ids {
				if id == *row.activeProxyID {
					valid = true
					break
				}
			}
		}
		if !valid && len(ids) > 0 {
			first := ids[0]
			row.activeProxyID = &first
		}
	}

	if _, err := tx.Exec(ctx, `
		UPDATE proxy_pools SET
			routing_mode             = $1,
			manual_active_proxy_id   = $2,
			manual_force_disconnect  = $3,
			updated_at               = NOW()
		WHERE id = $4`, mode, row.activeProxyID, row.forceDisconnect, poolID); err != nil {
		return nil, "", fmt.Errorf("set routing mode: %w", err)
	}

	row.mode = mode
	state, err := r.routingState(ctx, tx, poolID, row)
	if err != nil {
		return nil, "", err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, "", fmt.Errorf("commit routing mode tx: %w", err)
	}
	return state, prevMode, nil
}

// SwitchManual atomically moves a pool's pinned upstream (next /
// previous / select) and puts the pool in manual mode. The
// FOR UPDATE row lock serialises concurrent switches, so each operation
// advances exactly one step from the state left by the previous one.
func (r *PoolRepository) SwitchManual(ctx context.Context, poolID int, op string, targetID *int) (*models.ManualRoutingState, error) {
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin manual switch tx: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after successful commit

	row, err := r.lockRoutingRow(ctx, tx, poolID)
	if err != nil {
		return nil, err
	}

	ids, err := poolMemberIDs(ctx, tx, poolID)
	if err != nil {
		return nil, err
	}
	idx, err := manualTargetIndex(ids, row.activeProxyID, op, targetID)
	if err != nil {
		return nil, err
	}
	row.activeProxyID = &ids[idx]
	row.mode = models.RoutingModeManual

	if _, err := tx.Exec(ctx, `
		UPDATE proxy_pools SET
			routing_mode           = 'manual',
			manual_active_proxy_id = $1,
			updated_at             = NOW()
		WHERE id = $2`, row.activeProxyID, poolID); err != nil {
		return nil, fmt.Errorf("switch manual proxy: %w", err)
	}

	state, err := r.routingState(ctx, tx, poolID, row)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit manual switch tx: %w", err)
	}
	return state, nil
}
