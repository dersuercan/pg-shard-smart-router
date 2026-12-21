package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/dersuercan/pg-shard-smart-router/internal/admin"
	"github.com/dersuercan/pg-shard-smart-router/internal/config"
	"github.com/dersuercan/pg-shard-smart-router/internal/health"
	"github.com/dersuercan/pg-shard-smart-router/internal/metrics"
	"github.com/dersuercan/pg-shard-smart-router/internal/parser"
	"github.com/dersuercan/pg-shard-smart-router/internal/pool"
	"github.com/dersuercan/pg-shard-smart-router/internal/protocol"
	"github.com/dersuercan/pg-shard-smart-router/internal/router"
)

func main() {
	configPath := flag.String("config", "configs/config.yaml", "path to YAML configuration file")
	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		slog.Error("failed to load config", "path", *configPath, "error", err)
		os.Exit(1)
	}

	logger := newLogger(cfg.Server.LogLevel)
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	reg := prometheus.NewRegistry()
	m := metrics.New(reg)

	hc := health.NewChecker(cfg, logger)
	pools := pool.NewManager(cfg)
	defer pools.Close()

	analyzer := parser.NewAnalyzer(cfg.Routing.ShardKeyColumn, cfg.Routing.SessionParam)
	rtr := router.New(cfg, hc)

	pgServer := protocol.NewServer(cfg.Server.ListenAddr, analyzer, rtr, pools, m, logger)
	adminServer := admin.NewServer(cfg.Server.AdminAddr, rtr, hc, pools, reg, logger)

	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		hc.Start(ctx)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := adminServer.ListenAndServe(ctx); err != nil {
			logger.Error("admin server error", "error", err)
			stop()
		}
	}()

	if err := pgServer.ListenAndServe(ctx); err != nil {
		logger.Error("postgres server error", "error", err)
		stop()
	}

	logger.Info("shutting down gracefully")
	stop()
	wg.Wait()
	logger.Info("shutdown complete")
}

func newLogger(level string) *slog.Logger {
	var lvl slog.Level
	switch strings.ToLower(level) {
	case "debug":
		lvl = slog.LevelDebug
	case "warn", "warning":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}
	return slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: lvl}))
}
