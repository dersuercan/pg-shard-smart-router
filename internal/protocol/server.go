package protocol

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"

	"github.com/dersuercan/pg-shard-smart-router/internal/metrics"
	"github.com/dersuercan/pg-shard-smart-router/internal/parser"
	"github.com/dersuercan/pg-shard-smart-router/internal/pool"
	"github.com/dersuercan/pg-shard-smart-router/internal/router"
)

type Server struct {
	listenAddr string
	analyzer   *parser.Analyzer
	router     *router.Router
	pools      *pool.Manager
	metrics    *metrics.Metrics
	logger     *slog.Logger

	wg     sync.WaitGroup
	nextID atomic.Uint64
}

func NewServer(
	listenAddr string,
	analyzer *parser.Analyzer,
	rtr *router.Router,
	pools *pool.Manager,
	m *metrics.Metrics,
	logger *slog.Logger,
) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	return &Server{
		listenAddr: listenAddr,
		analyzer:   analyzer,
		router:     rtr,
		pools:      pools,
		metrics:    m,
		logger:     logger,
	}
}

func (s *Server) ListenAndServe(ctx context.Context) error {
	ln, err := net.Listen("tcp", s.listenAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", s.listenAddr, err)
	}
	return s.Serve(ctx, ln)
}

func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	s.logger.Info("postgres router listening", "addr", ln.Addr().String())

	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				break
			}
			s.logger.Error("accept client connection failed", "error", err)
			continue
		}

		sessionID := s.nextID.Add(1)
		s.wg.Add(1)
		go func(c net.Conn, id uint64) {
			defer s.wg.Done()
			if s.metrics != nil {
				s.metrics.ActiveClientConns.Inc()
				defer s.metrics.ActiveClientConns.Dec()
			}
			newSession(id, c, s.analyzer, s.router, s.pools, s.metrics, s.logger).serve(ctx)
		}(conn, sessionID)
	}

	s.wg.Wait()
	return nil
}
