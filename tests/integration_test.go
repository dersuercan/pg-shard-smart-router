//go:build integration

package tests

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dersuercan/pg-shard-smart-router/internal/config"
	"github.com/dersuercan/pg-shard-smart-router/internal/health"
	"github.com/dersuercan/pg-shard-smart-router/internal/parser"
	"github.com/dersuercan/pg-shard-smart-router/internal/pool"
	"github.com/dersuercan/pg-shard-smart-router/internal/protocol"
	"github.com/dersuercan/pg-shard-smart-router/internal/router"
)

func startTestRouter(t *testing.T) (string, *router.Router, func()) {
	t.Helper()

	cfg, err := config.Load("../configs/config.yaml")
	if err != nil {
		t.Fatalf("load config: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	hc := health.NewChecker(cfg, nil)
	hc.ProbeAll(ctx)

	pools := pool.NewManager(cfg)
	analyzer := parser.NewAnalyzer(cfg.Routing.ShardKeyColumn, cfg.Routing.SessionParam)
	rtr := router.New(cfg, hc)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		cancel()
		pools.Close()
		t.Fatalf("listen: %v", err)
	}

	srv := protocol.NewServer(ln.Addr().String(), analyzer, rtr, pools, nil, nil)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(ctx, ln)
	}()

	return ln.Addr().String(), rtr, func() {
		cancel()
		<-done
		pools.Close()
	}
}

func connectRouter(t *testing.T, addr, user string) *pgx.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	dsn := fmt.Sprintf("postgres://%s:postgres@%s/app?sslmode=disable", user, addr)
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	cfg.DefaultQueryExecMode = pgx.QueryExecModeExec
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("connect router: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

func connectDirect(t *testing.T, port int) *pgx.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	dsn := fmt.Sprintf("postgres://postgres:postgres@127.0.0.1:%d/app?sslmode=disable", port)
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect direct port %d: %v", port, err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

func TestEndToEndShardingAndReadWriteSplit(t *testing.T) {
	addr, rtr, cleanup := startTestRouter(t)
	defer cleanup()

	ctx := context.Background()
	conn := connectRouter(t, addr, "postgres")
	shard0 := connectDirect(t, 5433)
	shard1 := connectDirect(t, 5435)

	var tenantA, tenantB string
	for i := 0; i < 100; i++ {
		k := fmt.Sprintf("it-tenant-%d-%d", time.Now().UnixNano(), i)
		sh, err := rtr.ResolveShard(k)
		if err != nil {
			t.Fatalf("resolve shard: %v", err)
		}
		if sh == "shard-0" && tenantA == "" {
			tenantA = k
		}
		if sh == "shard-1" && tenantB == "" {
			tenantB = k
		}
		if tenantA != "" && tenantB != "" {
			break
		}
	}
	if tenantA == "" || tenantB == "" {
		t.Fatal("failed to find tenants mapping to both shards")
	}

	if _, err := conn.Exec(ctx, "INSERT INTO events (tenant_id, event_type, payload) VALUES ($1, $2, $3)", tenantA, "signup", `{"shard":0}`); err != nil {
		t.Fatalf("insert tenantA: %v", err)
	}
	if _, err := conn.Exec(ctx, "INSERT INTO events (tenant_id, event_type, payload) VALUES ($1, $2, $3)", tenantB, "signup", `{"shard":1}`); err != nil {
		t.Fatalf("insert tenantB: %v", err)
	}

	var countAOn0, countAOn1 int
	_ = shard0.QueryRow(ctx, "SELECT count(*) FROM events WHERE tenant_id = $1", tenantA).Scan(&countAOn0)
	_ = shard1.QueryRow(ctx, "SELECT count(*) FROM events WHERE tenant_id = $1", tenantA).Scan(&countAOn1)
	if countAOn0 != 1 || countAOn1 != 0 {
		t.Fatalf("tenantA placement wrong: shard-0=%d shard-1=%d", countAOn0, countAOn1)
	}

	var countBOn0, countBOn1 int
	_ = shard0.QueryRow(ctx, "SELECT count(*) FROM events WHERE tenant_id = $1", tenantB).Scan(&countBOn0)
	_ = shard1.QueryRow(ctx, "SELECT count(*) FROM events WHERE tenant_id = $1", tenantB).Scan(&countBOn1)
	if countBOn0 != 0 || countBOn1 != 1 {
		t.Fatalf("tenantB placement wrong: shard-0=%d shard-1=%d", countBOn0, countBOn1)
	}

	var payload string
	var inRecovery bool
	if err := conn.QueryRow(ctx, "/*+ route:primary */ SELECT payload, pg_is_in_recovery() FROM events WHERE tenant_id = $1", tenantA).Scan(&payload, &inRecovery); err != nil {
		t.Fatalf("hint-primary read failed: %v", err)
	}
	if payload != `{"shard":0}` || inRecovery {
		t.Fatalf("expected primary read with payload={shard:0}, got payload=%q inRecovery=%v", payload, inRecovery)
	}

	if err := conn.QueryRow(ctx, "/*+ route:replica */ SELECT pg_is_in_recovery() FROM events WHERE tenant_id = $1 LIMIT 1", tenantA).Scan(&inRecovery); err != nil {
		t.Fatalf("hint-replica read failed: %v", err)
	}
	if !inRecovery {
		t.Fatalf("expected replica read (pg_is_in_recovery=true), got false")
	}

	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO events (tenant_id, event_type) VALUES ($1, $2)", tenantA, "tx-ok"); err != nil {
		t.Fatalf("tx insert tenantA: %v", err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO events (tenant_id, event_type) VALUES ($1, $2)", tenantB, "tx-cross-shard"); err == nil {
		t.Fatal("expected cross-shard transaction error, got nil")
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit tx: %v", err)
	}

	tenantConn := connectRouter(t, addr, "postgres."+tenantA)
	var cnt int
	if err := tenantConn.QueryRow(ctx, "SELECT count(*) FROM events").Scan(&cnt); err != nil {
		t.Fatalf("session-scoped query failed: %v", err)
	}
	if cnt < 2 {
		t.Fatalf("expected at least 2 rows on shard-0 for tenantA session, got %d", cnt)
	}
}
