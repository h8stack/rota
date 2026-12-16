package repository

import (
	"context"
	"errors"
	"fmt"

	"github.com/alpkeskin/rota/core/internal/models"
	"github.com/jackc/pgx/v5"
)

// LoadRoutingSnapshot loads everything a pool routing module needs for one
// refresh: the pool's rotation and manual-routing state plus its active/idle
// member proxies. A deleted pool yields an empty automatic snapshot so live
// selectors converge instead of failing refresh forever.
func (r *PoolRepository) LoadRoutingSnapshot(ctx context.Context, poolID int) (*models.PoolRoutingSnapshot, error) {
	snapshot := &models.PoolRoutingSnapshot{
		PoolID:      poolID,
		RoutingMode: models.RoutingModeAutomatic,
	}

	err := r.db.Pool.QueryRow(ctx, `
		SELECT COALESCE(routing_mode,'automatic'), rotation_method, stick_count,
		       manual_active_proxy_id
		FROM proxy_pools WHERE id = $1`, poolID).Scan(
		&snapshot.RoutingMode, &snapshot.RotationMethod, &snapshot.StickCount,
		&snapshot.ManualActiveProxyID,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		snapshot.Deleted = true
		return snapshot, nil
	}
	if err != nil {
		return nil, fmt.Errorf("load pool routing state: %w", err)
	}

	rows, err := r.db.Pool.Query(ctx, `
		SELECT p.id, p.address, p.protocol, p.username, p.password,
		       p.status, p.requests, p.successful_requests, p.failed_requests,
		       p.avg_response_time, p.last_check, p.last_error, p.created_at, p.updated_at
		FROM proxies p
		JOIN pool_proxies pp ON pp.proxy_id = p.id
		WHERE pp.pool_id = $1
		  AND p.status IN ('active', 'idle')
		ORDER BY p.id
	`, poolID)
	if err != nil {
		return nil, fmt.Errorf("load pool routing proxies: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var p models.Proxy
		if err := rows.Scan(
			&p.ID, &p.Address, &p.Protocol, &p.Username, &p.Password,
			&p.Status, &p.Requests, &p.SuccessfulRequests, &p.FailedRequests,
			&p.AvgResponseTime, &p.LastCheck, &p.LastError, &p.CreatedAt, &p.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan pool routing proxy: %w", err)
		}
		snapshot.Proxies = append(snapshot.Proxies, &p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate pool routing proxies: %w", err)
	}

	return snapshot, nil
}
