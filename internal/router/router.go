package router

import (
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/dersuercan/pg-shard-smart-router/internal/config"
	"github.com/dersuercan/pg-shard-smart-router/internal/parser"
)

var (
	ErrMissingShardKey  = errors.New("shard key required: include shard key column in query or set session tenant context")
	ErrShardNotFound    = errors.New("target shard not found")
	ErrShardUnavailable = errors.New("target shard primary is unhealthy")
)

type Role string

const (
	RolePrimary Role = "primary"
	RoleReplica Role = "replica"
)

type HealthChecker interface {
	IsHealthy(nodeID string) bool
}

type RouteRequest struct {
	Kind          parser.StmtKind
	ShardKey      string
	InTx          bool
	PinnedShardID string
	LastWriteAt   map[string]time.Time
}

type Target struct {
	ShardID string
	Node    config.NodeConfig
	Role    Role
	Reason  string
}

type shardEntry struct {
	cfg     config.ShardConfig
	rrIndex atomic.Uint64
}

type Router struct {
	ring       *HashRing
	shards     map[string]*shardEntry
	shardOrder []string
	health     HealthChecker
	ryowWindow time.Duration
	nowFn      func() time.Time
}

func New(cfg *config.Config, health HealthChecker) *Router {
	shards := make(map[string]*shardEntry, len(cfg.Shards))
	order := make([]string, 0, len(cfg.Shards))

	for _, sc := range cfg.Shards {
		shards[sc.ID] = &shardEntry{cfg: sc}
		order = append(order, sc.ID)
	}

	return &Router{
		ring:       NewHashRing(cfg.Routing.VirtualNodes, order...),
		shards:     shards,
		shardOrder: order,
		health:     health,
		ryowWindow: cfg.Routing.RYOWWindow,
		nowFn:      time.Now,
	}
}

func (r *Router) ResolveShard(shardKey string) (string, error) {
	if shardKey == "" {
		return "", ErrMissingShardKey
	}
	shardID, ok := r.ring.Get(shardKey)
	if !ok {
		return "", ErrShardNotFound
	}
	return shardID, nil
}

func (r *Router) Route(req RouteRequest) (Target, error) {
	if req.Kind == parser.StmtSystem && req.ShardKey == "" && req.PinnedShardID == "" {
		for _, id := range r.shardOrder {
			if target, err := r.primaryTarget(id, r.shards[id].cfg.Primary, "system"); err == nil {
				return target, nil
			}
		}
		return Target{}, ErrShardUnavailable
	}

	shardID := req.PinnedShardID
	if shardID == "" {
		var err error
		shardID, err = r.ResolveShard(req.ShardKey)
		if err != nil {
			return Target{}, err
		}
	}

	entry, ok := r.shards[shardID]
	if !ok {
		return Target{}, fmt.Errorf("%w: %s", ErrShardNotFound, shardID)
	}

	if req.InTx || req.Kind != parser.StmtRead {
		reason := "write"
		if req.InTx {
			reason = "tx"
		} else if req.Kind == parser.StmtSystem {
			reason = "system"
		}
		return r.primaryTarget(shardID, entry.cfg.Primary, reason)
	}

	if r.withinRYOW(req.LastWriteAt, shardID) && r.isHealthy(entry.cfg.Primary.ID) {
		return Target{ShardID: shardID, Node: entry.cfg.Primary, Role: RolePrimary, Reason: "ryow"}, nil
	}

	if replica, ok := r.pickHealthyReplica(entry); ok {
		return Target{ShardID: shardID, Node: replica, Role: RoleReplica, Reason: "replica"}, nil
	}

	return r.primaryTarget(shardID, entry.cfg.Primary, "primary-fallback")
}

func (r *Router) Shards() []config.ShardConfig {
	out := make([]config.ShardConfig, 0, len(r.shardOrder))
	for _, id := range r.shardOrder {
		out = append(out, r.shards[id].cfg)
	}
	return out
}

func (r *Router) primaryTarget(shardID string, node config.NodeConfig, reason string) (Target, error) {
	if !r.isHealthy(node.ID) {
		return Target{}, fmt.Errorf("%w: %s", ErrShardUnavailable, node.ID)
	}
	return Target{ShardID: shardID, Node: node, Role: RolePrimary, Reason: reason}, nil
}

func (r *Router) withinRYOW(lastWriteAt map[string]time.Time, shardID string) bool {
	if r.ryowWindow <= 0 || lastWriteAt == nil {
		return false
	}
	t, ok := lastWriteAt[shardID]
	return ok && r.nowFn().Sub(t) < r.ryowWindow
}

func (r *Router) pickHealthyReplica(entry *shardEntry) (config.NodeConfig, bool) {
	n := len(entry.cfg.Replicas)
	if n == 0 {
		return config.NodeConfig{}, false
	}
	start := int(entry.rrIndex.Add(1)-1) % n
	for i := 0; i < n; i++ {
		cand := entry.cfg.Replicas[(start+i)%n]
		if r.isHealthy(cand.ID) {
			return cand, true
		}
	}
	return config.NodeConfig{}, false
}

func (r *Router) isHealthy(nodeID string) bool {
	return r.health == nil || r.health.IsHealthy(nodeID)
}
