package pool

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/dersuercan/pg-shard-smart-router/internal/config"
)

var (
	ErrPoolClosed     = errors.New("connection pool is closed")
	ErrAcquireTimeout = errors.New("timed out acquiring backend connection")
	ErrUnknownNode    = errors.New("unknown backend node")
)

type PoolStats struct {
	NodeID  string `json:"node_id"`
	MaxOpen int    `json:"max_open"`
	Open    int64  `json:"open"`
	InUse   int64  `json:"in_use"`
	Idle    int    `json:"idle"`
}

type NodePool struct {
	node   config.NodeConfig
	cfg    config.PoolConfig
	dialFn func(ctx context.Context, node config.NodeConfig, timeout time.Duration) (*BackendConn, error)

	sem    chan struct{}
	idle   chan *BackendConn
	closed atomic.Bool

	openCount  atomic.Int64
	inUseCount atomic.Int64
}

func NewNodePool(node config.NodeConfig, cfg config.PoolConfig) *NodePool {
	return &NodePool{
		node:   node,
		cfg:    cfg,
		dialFn: DialBackend,
		sem:    make(chan struct{}, cfg.MaxOpenConns),
		idle:   make(chan *BackendConn, cfg.MaxIdleConns),
	}
}

func (p *NodePool) Acquire(ctx context.Context) (*BackendConn, error) {
	if p.closed.Load() {
		return nil, ErrPoolClosed
	}

	acquireCtx := ctx
	if p.cfg.AcquireTimeout > 0 {
		var cancel context.CancelFunc
		acquireCtx, cancel = context.WithTimeout(ctx, p.cfg.AcquireTimeout)
		defer cancel()
	}

	select {
	case p.sem <- struct{}{}:
	case <-acquireCtx.Done():
		if errors.Is(acquireCtx.Err(), context.DeadlineExceeded) {
			return nil, fmt.Errorf("%w for %s", ErrAcquireTimeout, p.node.ID)
		}
		return nil, acquireCtx.Err()
	}

	if p.closed.Load() {
		<-p.sem
		return nil, ErrPoolClosed
	}

	if conn := p.popIdle(); conn != nil {
		p.inUseCount.Add(1)
		return conn, nil
	}

	conn, err := p.dialFn(acquireCtx, p.node, p.cfg.ConnectTimeout)
	if err != nil {
		<-p.sem
		return nil, err
	}
	p.openCount.Add(1)
	p.inUseCount.Add(1)
	return conn, nil
}

func (p *NodePool) popIdle() *BackendConn {
	for {
		select {
		case conn := <-p.idle:
			if p.cfg.IdleTimeout > 0 && time.Since(conn.lastUsed) > p.cfg.IdleTimeout {
				_ = conn.Close()
				p.openCount.Add(-1)
				continue
			}
			return conn
		default:
			return nil
		}
	}
}

func (p *NodePool) Release(conn *BackendConn) {
	if conn == nil {
		return
	}
	p.inUseCount.Add(-1)
	conn.lastUsed = time.Now()

	if p.closed.Load() {
		_ = conn.Close()
		p.openCount.Add(-1)
		<-p.sem
		return
	}

	select {
	case p.idle <- conn:
	default:
		_ = conn.Close()
		p.openCount.Add(-1)
	}
	<-p.sem
}

func (p *NodePool) Discard(conn *BackendConn) {
	if conn == nil {
		return
	}
	p.inUseCount.Add(-1)
	_ = conn.Close()
	p.openCount.Add(-1)
	<-p.sem
}

func (p *NodePool) Stats() PoolStats {
	return PoolStats{
		NodeID:  p.node.ID,
		MaxOpen: p.cfg.MaxOpenConns,
		Open:    p.openCount.Load(),
		InUse:   p.inUseCount.Load(),
		Idle:    len(p.idle),
	}
}

func (p *NodePool) Close() {
	if !p.closed.CompareAndSwap(false, true) {
		return
	}
	for {
		select {
		case conn := <-p.idle:
			_ = conn.Close()
			p.openCount.Add(-1)
		default:
			return
		}
	}
}

type Manager struct {
	pools map[string]*NodePool
}

func NewManager(cfg *config.Config) *Manager {
	pools := make(map[string]*NodePool)
	for _, s := range cfg.Shards {
		pools[s.Primary.ID] = NewNodePool(s.Primary, cfg.Pool)
		for _, r := range s.Replicas {
			pools[r.ID] = NewNodePool(r, cfg.Pool)
		}
	}
	return &Manager{pools: pools}
}

func (m *Manager) Acquire(ctx context.Context, nodeID string) (*BackendConn, error) {
	p, ok := m.pools[nodeID]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrUnknownNode, nodeID)
	}
	return p.Acquire(ctx)
}

func (m *Manager) Release(conn *BackendConn) {
	if conn == nil {
		return
	}
	if p, ok := m.pools[conn.NodeID()]; ok {
		p.Release(conn)
	}
}

func (m *Manager) Discard(conn *BackendConn) {
	if conn == nil {
		return
	}
	if p, ok := m.pools[conn.NodeID()]; ok {
		p.Discard(conn)
	}
}

func (m *Manager) AllStats() map[string]PoolStats {
	out := make(map[string]PoolStats, len(m.pools))
	for id, p := range m.pools {
		out[id] = p.Stats()
	}
	return out
}

func (m *Manager) Close() {
	for _, p := range m.pools {
		p.Close()
	}
}
