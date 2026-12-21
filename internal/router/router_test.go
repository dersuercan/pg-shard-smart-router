package router

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/dersuercan/pg-shard-smart-router/internal/config"
	"github.com/dersuercan/pg-shard-smart-router/internal/parser"
)

type stubHealth map[string]bool

func (s stubHealth) IsHealthy(nodeID string) bool {
	ok, exists := s[nodeID]
	if !exists {
		return true
	}
	return ok
}

func testConfig() *config.Config {
	return &config.Config{
		Routing: config.RoutingConfig{
			ShardKeyColumn: "tenant_id",
			VirtualNodes:   128,
			RYOWWindow:     2 * time.Second,
		},
		Shards: []config.ShardConfig{
			{
				ID: "shard-0",
				Primary: config.NodeConfig{
					ID: "shard-0-primary", Host: "127.0.0.1", Port: 5433, User: "pg", Database: "app",
				},
				Replicas: []config.NodeConfig{
					{ID: "shard-0-replica-0", Host: "127.0.0.1", Port: 5434, User: "pg", Database: "app"},
					{ID: "shard-0-replica-1", Host: "127.0.0.1", Port: 5444, User: "pg", Database: "app"},
				},
			},
			{
				ID: "shard-1",
				Primary: config.NodeConfig{
					ID: "shard-1-primary", Host: "127.0.0.1", Port: 5435, User: "pg", Database: "app",
				},
				Replicas: []config.NodeConfig{
					{ID: "shard-1-replica-0", Host: "127.0.0.1", Port: 5436, User: "pg", Database: "app"},
				},
			},
		},
	}
}

func TestHashRingDistribution(t *testing.T) {
	ring := NewHashRing(128, "shard-0", "shard-1")

	counts := map[string]int{}
	for i := 0; i < 1000; i++ {
		shard, ok := ring.Get(fmt.Sprintf("tenant-%d", i))
		if !ok {
			t.Fatal("expected shard from non-empty ring")
		}
		counts[shard]++
	}
	for id, c := range counts {
		if c < 350 {
			t.Errorf("shard %s got only %d/1000 keys, distribution too skewed", id, c)
		}
	}
}

func TestRouterReadWriteAndRYOW(t *testing.T) {
	r := New(testConfig(), stubHealth{})
	now := time.Now()
	r.nowFn = func() time.Time { return now }

	wTarget, err := r.Route(RouteRequest{
		Kind:     parser.StmtWrite,
		ShardKey: "tenant-42",
	})
	if err != nil {
		t.Fatalf("write route failed: %v", err)
	}
	if wTarget.Role != RolePrimary || wTarget.Reason != "write" {
		t.Fatalf("expected primary/write, got %s/%s", wTarget.Role, wTarget.Reason)
	}

	rTarget, err := r.Route(RouteRequest{
		Kind:     parser.StmtRead,
		ShardKey: "tenant-42",
	})
	if err != nil {
		t.Fatalf("read route failed: %v", err)
	}
	if rTarget.Role != RoleReplica || rTarget.Reason != "replica" {
		t.Fatalf("expected replica/replica, got %s/%s", rTarget.Role, rTarget.Reason)
	}
	if rTarget.ShardID != wTarget.ShardID {
		t.Fatalf("read shard %s != write shard %s", rTarget.ShardID, wTarget.ShardID)
	}

	ryowTarget, err := r.Route(RouteRequest{
		Kind:        parser.StmtRead,
		ShardKey:    "tenant-42",
		LastWriteAt: map[string]time.Time{wTarget.ShardID: now.Add(-500 * time.Millisecond)},
	})
	if err != nil {
		t.Fatalf("ryow route failed: %v", err)
	}
	if ryowTarget.Role != RolePrimary || ryowTarget.Reason != "ryow" {
		t.Fatalf("expected primary/ryow, got %s/%s", ryowTarget.Role, ryowTarget.Reason)
	}

	afterRYOW, err := r.Route(RouteRequest{
		Kind:        parser.StmtRead,
		ShardKey:    "tenant-42",
		LastWriteAt: map[string]time.Time{wTarget.ShardID: now.Add(-3 * time.Second)},
	})
	if err != nil {
		t.Fatalf("post-ryow route failed: %v", err)
	}
	if afterRYOW.Role != RoleReplica {
		t.Fatalf("expected replica after RYOW window, got %s", afterRYOW.Role)
	}
}

func TestRouterReplicaFailoverAndUnhealthyPrimary(t *testing.T) {
	health := stubHealth{
		"shard-0-replica-0": false,
		"shard-0-replica-1": false,
		"shard-1-replica-0": false,
	}
	r := New(testConfig(), health)

	target, err := r.Route(RouteRequest{
		Kind:     parser.StmtRead,
		ShardKey: "tenant-1",
	})
	if err != nil {
		t.Fatalf("expected fallback to primary, got err: %v", err)
	}
	if target.Role != RolePrimary || target.Reason != "primary-fallback" {
		t.Fatalf("expected primary/primary-fallback, got %s/%s", target.Role, target.Reason)
	}

	health[target.Node.ID] = false
	_, err = r.Route(RouteRequest{
		Kind:     parser.StmtWrite,
		ShardKey: "tenant-1",
	})
	if !errors.Is(err, ErrShardUnavailable) {
		t.Fatalf("expected ErrShardUnavailable, got %v", err)
	}
}

func TestRouterMissingShardKey(t *testing.T) {
	r := New(testConfig(), stubHealth{})
	_, err := r.Route(RouteRequest{Kind: parser.StmtRead})
	if !errors.Is(err, ErrMissingShardKey) {
		t.Fatalf("expected ErrMissingShardKey, got %v", err)
	}
}
