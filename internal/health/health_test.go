package health

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dersuercan/pg-shard-smart-router/internal/config"
)

func TestCheckerThresholdAndRecovery(t *testing.T) {
	cfg := &config.Config{
		HealthCheck: config.HealthCheckConfig{
			Interval:         50 * time.Millisecond,
			Timeout:          50 * time.Millisecond,
			FailureThreshold: 2,
		},
		Shards: []config.ShardConfig{
			{
				ID:      "shard-0",
				Primary: config.NodeConfig{ID: "p0", Host: "127.0.0.1", Port: 5433, User: "pg", Database: "app"},
			},
		},
	}

	var shouldFail bool
	checker := NewChecker(cfg, nil)
	checker.probeFn = func(_ context.Context, _ config.NodeConfig, _ time.Duration) error {
		if shouldFail {
			return errors.New("connection refused")
		}
		return nil
	}

	ctx := context.Background()
	shouldFail = true

	checker.ProbeAll(ctx)
	if !checker.IsHealthy("p0") {
		t.Fatal("expected node to remain healthy after 1st failure")
	}

	checker.ProbeAll(ctx)
	if checker.IsHealthy("p0") {
		t.Fatal("expected node to be marked unhealthy after 2nd failure")
	}

	shouldFail = false
	checker.ProbeAll(ctx)
	if !checker.IsHealthy("p0") {
		t.Fatal("expected node to recover after successful probe")
	}
}
