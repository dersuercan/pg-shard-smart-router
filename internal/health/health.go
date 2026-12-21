package health

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/dersuercan/pg-shard-smart-router/internal/config"
	"github.com/dersuercan/pg-shard-smart-router/internal/pool"
)

type NodeStatus struct {
	NodeID              string    `json:"node_id"`
	Addr                string    `json:"addr"`
	Healthy             bool      `json:"healthy"`
	ConsecutiveFailures int       `json:"consecutive_failures"`
	LatencyMs           float64   `json:"latency_ms"`
	LastChecked         time.Time `json:"last_checked"`
	LastError           string    `json:"last_error,omitempty"`
}

type ProbeFunc func(ctx context.Context, node config.NodeConfig, timeout time.Duration) error

type Checker struct {
	nodes            []config.NodeConfig
	interval         time.Duration
	timeout          time.Duration
	failureThreshold int
	probeFn          ProbeFunc
	logger           *slog.Logger

	mu     sync.RWMutex
	status map[string]*NodeStatus
}

func NewChecker(cfg *config.Config, logger *slog.Logger) *Checker {
	var nodes []config.NodeConfig
	status := make(map[string]*NodeStatus)

	addNode := func(n config.NodeConfig) {
		nodes = append(nodes, n)
		status[n.ID] = &NodeStatus{
			NodeID:  n.ID,
			Addr:    n.Addr(),
			Healthy: true,
		}
	}

	for _, s := range cfg.Shards {
		addNode(s.Primary)
		for _, r := range s.Replicas {
			addNode(r)
		}
	}

	if logger == nil {
		logger = slog.Default()
	}

	return &Checker{
		nodes:            nodes,
		interval:         cfg.HealthCheck.Interval,
		timeout:          cfg.HealthCheck.Timeout,
		failureThreshold: cfg.HealthCheck.FailureThreshold,
		probeFn:          defaultProbe,
		logger:           logger,
		status:           status,
	}
}

func defaultProbe(ctx context.Context, node config.NodeConfig, timeout time.Duration) error {
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	conn, err := pool.DialBackend(probeCtx, node, timeout)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	return conn.Ping(probeCtx)
}

func (c *Checker) Start(ctx context.Context) {
	c.ProbeAll(ctx)

	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.ProbeAll(ctx)
		}
	}
}

func (c *Checker) ProbeAll(ctx context.Context) {
	var wg sync.WaitGroup
	for _, n := range c.nodes {
		wg.Add(1)
		go func(node config.NodeConfig) {
			defer wg.Done()
			c.probeOne(ctx, node)
		}(n)
	}
	wg.Wait()
}

func (c *Checker) probeOne(ctx context.Context, node config.NodeConfig) {
	start := time.Now()
	err := c.probeFn(ctx, node, c.timeout)
	latency := float64(time.Since(start).Microseconds()) / 1000.0

	c.mu.Lock()
	defer c.mu.Unlock()

	st := c.status[node.ID]
	st.LastChecked = time.Now()
	st.LatencyMs = latency

	if err == nil {
		if !st.Healthy {
			c.logger.Info("backend node recovered", "node_id", node.ID, "addr", node.Addr())
		}
		st.Healthy = true
		st.ConsecutiveFailures = 0
		st.LastError = ""
		return
	}

	st.ConsecutiveFailures++
	st.LastError = err.Error()
	if st.ConsecutiveFailures >= c.failureThreshold && st.Healthy {
		st.Healthy = false
		c.logger.Warn("backend node marked unhealthy",
			"node_id", node.ID,
			"addr", node.Addr(),
			"failures", st.ConsecutiveFailures,
			"error", err,
		)
	}
}

func (c *Checker) IsHealthy(nodeID string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	st, ok := c.status[nodeID]
	return ok && st.Healthy
}

func (c *Checker) Snapshot() map[string]NodeStatus {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make(map[string]NodeStatus, len(c.status))
	for id, st := range c.status {
		out[id] = *st
	}
	return out
}
