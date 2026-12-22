package router

import (
	"errors"
	"fmt"
	"testing"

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

func TestRouterReadWriteAndHints(t *testing.T) {
	r := New(testConfig(), stubHealth{})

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

	hintPrimary, err := r.Route(RouteRequest{
		Kind:     parser.StmtRead,
		Hint:     parser.HintPrimary,
		ShardKey: "tenant-42",
	})
	if err != nil {
		t.Fatalf("hint-primary route failed: %v", err)
	}
	if hintPrimary.Role != RolePrimary || hintPrimary.Reason != "hint-primary" {
		t.Fatalf("expected primary/hint-primary, got %s/%s", hintPrimary.Role, hintPrimary.Reason)
	}

	hintReplica, err := r.Route(RouteRequest{
		Kind:     parser.StmtRead,
		Hint:     parser.HintReplica,
		ShardKey: "tenant-42",
	})
	if err != nil {
		t.Fatalf("hint-replica route failed: %v", err)
	}
	if hintReplica.Role != RoleReplica || hintReplica.Reason != "hint-replica" {
		t.Fatalf("expected replica/hint-replica, got %s/%s", hintReplica.Role, hintReplica.Reason)
	}

	writeWithReplicaHint, err := r.Route(RouteRequest{
		Kind:     parser.StmtWrite,
		Hint:     parser.HintReplica,
		ShardKey: "tenant-42",
	})
	if err != nil {
		t.Fatalf("write with replica hint failed: %v", err)
	}
	if writeWithReplicaHint.Role != RolePrimary {
		t.Fatalf("writes must always route to primary, got %s", writeWithReplicaHint.Role)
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
