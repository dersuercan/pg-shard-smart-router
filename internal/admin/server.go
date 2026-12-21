package admin

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/dersuercan/pg-shard-smart-router/internal/health"
	"github.com/dersuercan/pg-shard-smart-router/internal/parser"
	"github.com/dersuercan/pg-shard-smart-router/internal/pool"
	"github.com/dersuercan/pg-shard-smart-router/internal/router"
)

type Server struct {
	httpServer *http.Server
	router     *router.Router
	health     *health.Checker
	pools      *pool.Manager
	logger     *slog.Logger
}

func NewServer(
	addr string,
	rtr *router.Router,
	hc *health.Checker,
	pools *pool.Manager,
	reg prometheus.Gatherer,
	logger *slog.Logger,
) *Server {
	if logger == nil {
		logger = slog.Default()
	}

	s := &Server{
		router: rtr,
		health: hc,
		pools:  pools,
		logger: logger,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET /admin/shards", s.handleShards)
	mux.HandleFunc("GET /admin/route", s.handleRoute)
	if reg != nil {
		mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	}

	s.httpServer = &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	return s
}

func (s *Server) ListenAndServe(ctx context.Context) error {
	s.logger.Info("admin http server listening", "addr", s.httpServer.Addr)

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = s.httpServer.Shutdown(shutdownCtx)
	}()

	err := s.httpServer.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	snap := s.health.Snapshot()
	healthyPrimaries := 0
	for _, sh := range s.router.Shards() {
		if st, ok := snap[sh.Primary.ID]; ok && st.Healthy {
			healthyPrimaries++
		}
	}

	status := http.StatusOK
	state := "ok"
	if healthyPrimaries == 0 {
		status = http.StatusServiceUnavailable
		state = "degraded"
	}
	writeJSON(w, status, map[string]any{
		"status":            state,
		"healthy_primaries": healthyPrimaries,
		"total_shards":      len(s.router.Shards()),
	})
}

type nodeView struct {
	ID     string            `json:"id"`
	Addr   string            `json:"addr"`
	Health health.NodeStatus `json:"health"`
	Pool   pool.PoolStats    `json:"pool"`
}

type shardView struct {
	ID       string     `json:"id"`
	Primary  nodeView   `json:"primary"`
	Replicas []nodeView `json:"replicas"`
}

func (s *Server) handleShards(w http.ResponseWriter, _ *http.Request) {
	healthSnap := s.health.Snapshot()
	poolSnap := s.pools.AllStats()

	shards := s.router.Shards()
	out := make([]shardView, 0, len(shards))

	for _, sh := range shards {
		sv := shardView{
			ID: sh.ID,
			Primary: nodeView{
				ID:     sh.Primary.ID,
				Addr:   sh.Primary.Addr(),
				Health: healthSnap[sh.Primary.ID],
				Pool:   poolSnap[sh.Primary.ID],
			},
			Replicas: make([]nodeView, 0, len(sh.Replicas)),
		}
		for _, r := range sh.Replicas {
			sv.Replicas = append(sv.Replicas, nodeView{
				ID:     r.ID,
				Addr:   r.Addr(),
				Health: healthSnap[r.ID],
				Pool:   poolSnap[r.ID],
			})
		}
		out = append(out, sv)
	}

	writeJSON(w, http.StatusOK, map[string]any{"shards": out})
}

func (s *Server) handleRoute(w http.ResponseWriter, r *http.Request) {
	key := r.URL.Query().Get("key")
	kind := parser.StmtRead
	if strings.EqualFold(r.URL.Query().Get("op"), "write") {
		kind = parser.StmtWrite
	}

	target, err := s.router.Route(router.RouteRequest{
		Kind:     kind,
		ShardKey: key,
	})
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"shard_key": key,
		"shard_id":  target.ShardID,
		"node_id":   target.Node.ID,
		"addr":      target.Node.Addr(),
		"role":      target.Role,
		"reason":    target.Reason,
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
