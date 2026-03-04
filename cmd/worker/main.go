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
	deq := queue.NewDequeuer(rds)

	logger.Info("worker starting")

	// channels we support
	channels := []string{"SMS", "EMAIL", "PUSH"}

	// Simple loop: round-robin channels, each Dequeue blocks; so we run one goroutine per channel.
	for _, ch := range channels {
		channel := ch
		go func() {
			logger.Info("worker channel loop started", "channel", channel)
			for {
				select {
				case <-ctx.Done():
					logger.Info("worker channel loop stopped", "channel", channel)
					return
				default:
				}

				id, fromKey, err := deq.Dequeue(ctx, channel)
				if err != nil {
					// context canceled => normal shutdown
					if ctx.Err() != nil {
						return
					}
					logger.Error("dequeue failed", "err", err, "channel", channel)
					time.Sleep(250 * time.Millisecond)
					continue
				}

				n, err := repo.GetByID(ctx, id)
				if err != nil {
					logger.Error("db read failed", "err", err, "id", id, "from", fromKey)
					continue
				}
				if n == nil {
					logger.Error("notification not found (dropping)", "id", id, "from", fromKey)
					continue
				}

				logger.Info("dequeued notification",
					"id", n.ID,
					"channel", n.Channel,
					"priority", n.Priority,
					"status", n.Status,
					"correlationId", n.CorrelationID,
					"from", fromKey,
				)
			}
		}()
	}

	<-ctx.Done()
	logger.Info("worker stopped")
}
