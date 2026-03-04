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

	logger.Info("scheduler starting")

	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			logger.Info("scheduler stopped")
			return
		case <-ticker.C:
			items, err := repo.ListDueRetries(ctx, 50)
			if err != nil {
				logger.Error("list due retries failed", "err", err)
				continue
			}
			if len(items) == 0 {
				continue
			}

			for _, n := range items {
				if err := enq.Enqueue(ctx, n.Channel, n.Priority, n.ID); err != nil {
					logger.Error("re-enqueue failed", "err", err, "id", n.ID, "channel", n.Channel)
					continue
				}
				if err := repo.MarkQueuedAfterRetry(ctx, n.ID); err != nil {
					logger.Error("mark queued after retry failed", "err", err, "id", n.ID)
					continue
				}
				logger.Info("re-enqueued retry", "id", n.ID, "channel", n.Channel, "priority", n.Priority)
			}
		}
	}
}
