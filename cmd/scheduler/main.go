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
			// 1) Re-enqueue due retries (PENDING + next_retry_at <= now)
			items, err := repo.ListDueRetries(ctx, 50)
			if err != nil {
				logger.Error("list due retries failed", "err", err)
			} else {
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

			// 2) Enqueue due scheduled notifications (SCHEDULED + scheduled_at <= now)
			due, err := repo.ClaimDueScheduled(ctx, 200)
			if err != nil {
				logger.Error("claim due scheduled failed", "err", err)
			} else {
				for _, x := range due {
					if err := enq.Enqueue(ctx, x.Channel, x.Priority, x.ID); err != nil {
						logger.Error("enqueue scheduled failed", "err", err, "id", x.ID, "channel", x.Channel)
						_ = repo.MarkFailed(ctx, x.ID)
						continue
					}
					logger.Info("scheduled enqueued", "id", x.ID, "channel", x.Channel, "priority", x.Priority)
				}
			}

			// 3) Recover stuck PROCESSING notifications (crash/kill safety)
			stuck, err := repo.ListStuckProcessing(ctx, stuckAfter, 50)
			if err != nil {
				logger.Error("list stuck processing failed", "err", err)
				continue
			}

			for _, n := range stuck {
				// max attempts reached => FAIL
				if n.AttemptCount >= n.MaxAttempts {
					if err := repo.FailProcessing(ctx, n.ID); err != nil {
						logger.Error("fail stuck processing failed", "err", err, "id", n.ID)
						continue
					}
					logger.Error("stuck processing marked FAILED",
						"id", n.ID,
						"attempt", n.AttemptCount,
						"maxAttempts", n.MaxAttempts,
					)
					continue
				}

				// recover to pending for immediate retry
				if err := repo.RecoverProcessingToPending(ctx, n.ID); err != nil {
					logger.Error("recover stuck processing failed", "err", err, "id", n.ID)
					continue
				}
				logger.Info("stuck processing recovered to PENDING",
					"id", n.ID,
					"attempt", n.AttemptCount,
					"maxAttempts", n.MaxAttempts,
				)
			}
		}
	}
}
