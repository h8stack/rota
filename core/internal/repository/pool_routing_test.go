package repository

import (
	"context"
	"fmt"
	"os"
	"testing"

	"github.com/alpkeskin/rota/core/internal/database"
	"github.com/jackc/pgx/v5/pgxpool"
)

// TestLoadRoutingSnapshot exercises the snapshot seam used by shared pool
// routing modules. It is DB-gated like the other repository integration tests.
func TestLoadRoutingSnapshot(t *testing.T) {
	dsn := os.Getenv("ROTA_TEST_DSN")
	if dsn == "" {
		t.Skip("ROTA_TEST_DSN not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(pool.Close)

	if _, err := pool.Exec(ctx, manualTestDDL); err != nil {
		t.Fatalf("ddl: %v", err)
	}
	if _, err := pool.Exec(ctx, `ALTER TABLE proxy_pools ADD COLUMN IF NOT EXISTS stick_count INTEGER NOT NULL DEFAULT 10`); err != nil {
		t.Fatalf("add stick_count: %v", err)
	}

	suffix := fmt.Sprintf("%d-snapshot", os.Getpid())
	insertProxy := func(status string) int {
		t.Helper()
		var id int
		if err := pool.QueryRow(ctx,
			`INSERT INTO proxies (address, protocol, status) VALUES ($1, 'http', $2) RETURNING id`,
			fmt.Sprintf("10.9.0.1:8000-%s-%s", status, suffix), status).Scan(&id); err != nil {
			t.Fatalf("insert proxy: %v", err)
		}
		return id
	}
	activeID := insertProxy("active")
	idleID := insertProxy("idle")
	failedID := insertProxy("failed")

	var poolID int
	if err := pool.QueryRow(ctx, `
		INSERT INTO proxy_pools (name, rotation_method, stick_count, routing_mode, manual_active_proxy_id)
		VALUES ($1, 'stick', 3, 'manual', $2) RETURNING id`,
		"snapshot-"+suffix, activeID).Scan(&poolID); err != nil {
		t.Fatalf("insert pool: %v", err)
	}
	t.Cleanup(func() {
		pool.Exec(context.Background(), `DELETE FROM proxy_pools WHERE id = $1`, poolID)
		pool.Exec(context.Background(), `DELETE FROM proxies WHERE id = ANY($1)`, []int{activeID, idleID, failedID})
	})
	for _, id := range []int{activeID, idleID, failedID} {
		if _, err := pool.Exec(ctx, `INSERT INTO pool_proxies (pool_id, proxy_id) VALUES ($1, $2)`, poolID, id); err != nil {
			t.Fatalf("add member: %v", err)
		}
	}

	repo := NewPoolRepository(&database.DB{Pool: pool})
	snapshot, err := repo.LoadRoutingSnapshot(ctx, poolID)
	if err != nil {
		t.Fatalf("LoadRoutingSnapshot: %v", err)
	}
	if snapshot.Deleted || snapshot.PoolID != poolID || snapshot.RotationMethod != "stick" || snapshot.StickCount != 3 || snapshot.RoutingMode != "manual" {
		t.Fatalf("snapshot metadata wrong: %+v", snapshot)
	}
	if snapshot.ManualActiveProxyID == nil || *snapshot.ManualActiveProxyID != activeID {
		t.Fatalf("manual active id = %v, want %d", snapshot.ManualActiveProxyID, activeID)
	}
	if len(snapshot.Proxies) != 2 || snapshot.Proxies[0].ID != activeID || snapshot.Proxies[1].ID != idleID {
		t.Fatalf("snapshot proxies = %+v, want active %d then idle %d (failed excluded)", snapshot.Proxies, activeID, idleID)
	}

	if _, err := pool.Exec(ctx, `DELETE FROM proxy_pools WHERE id = $1`, poolID); err != nil {
		t.Fatalf("delete pool: %v", err)
	}
	snapshot, err = repo.LoadRoutingSnapshot(ctx, poolID)
	if err != nil {
		t.Fatalf("LoadRoutingSnapshot deleted pool: %v", err)
	}
	if !snapshot.Deleted || snapshot.RoutingMode != "automatic" || len(snapshot.Proxies) != 0 {
		t.Fatalf("deleted pool snapshot = %+v, want empty automatic snapshot", snapshot)
	}
}
