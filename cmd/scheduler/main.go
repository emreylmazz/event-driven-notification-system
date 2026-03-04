package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Kite1717/event-driven-notification-system/internal/config"
	"github.com/Kite1717/event-driven-notification-system/internal/observability"
	"github.com/Kite1717/event-driven-notification-system/internal/queue"
	"github.com/Kite1717/event-driven-notification-system/internal/store"
)

func main() {
	cfg := config.MustLoad()
	logger := observability.NewLogger(cfg.AppEnv)

	traceShutdown, err := observability.InitTracing(context.Background(), cfg, logger)
	if err != nil {
		logger.Error("tracing init failed", "err", err)
		os.Exit(1)
	}
	defer func() { _ = traceShutdown(context.Background()) }()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pg, err := store.NewPostgres(ctx, cfg.Database)
	if err != nil {
		logger.Error("postgres init failed", "err", err)
		os.Exit(1)
	}
	defer pg.Close()

	rds, err := queue.NewRedis(cfg.RedisURL)
	if err != nil {
		logger.Error("redis init failed", "err", err)
		os.Exit(1)
	}
	defer func() { _ = rds.Close() }()

	repo := store.NewNotificationRepo(pg)
	enq := queue.NewEnqueuer(rds)

	stuckAfter := 30 * time.Second

	logger.Info("scheduler starting", "stuckAfter", stuckAfter.String())

	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			logger.Info("scheduler stopped")
			return

		case <-ticker.C:
			_ = runSchedulerTick(ctx, repo, enq, stuckAfter, rds)
		}
	}
}
