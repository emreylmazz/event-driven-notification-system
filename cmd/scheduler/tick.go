package main

import (
	"context"
	"time"

	"github.com/Kite1717/event-driven-notification-system/internal/observability"
	"github.com/Kite1717/event-driven-notification-system/internal/queue"
	"github.com/Kite1717/event-driven-notification-system/internal/realtime"
	"github.com/Kite1717/event-driven-notification-system/internal/store"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

type schedulerRepo interface {
	ListDueRetries(ctx context.Context, limit int) ([]store.Notification, error)
	MarkQueuedAfterRetry(ctx context.Context, id string) error

	ClaimDueScheduled(ctx context.Context, limit int) ([]store.DueScheduledNotification, error)
	MarkFailed(ctx context.Context, id string) error

	ListStuckProcessing(ctx context.Context, stuckAfter time.Duration, limit int) ([]store.Notification, error)
	FailProcessing(ctx context.Context, id string) error
	RecoverProcessingToPending(ctx context.Context, id string) error
}

type schedulerEnqueuer interface {
	Enqueue(ctx context.Context, channel, priority, id string) error
}

func runSchedulerTick(ctx context.Context, repo schedulerRepo, enq schedulerEnqueuer, stuckAfter time.Duration, rds *queue.Redis) error {
	ctx, span := observability.Tracer().Start(
		ctx,
		"scheduler.tick",
		trace.WithAttributes(
			attribute.Int64("stuck_after_ms", stuckAfter.Milliseconds()),
		),
	)
	defer span.End()

	// 1) Re-enqueue due retries
	items, err := repo.ListDueRetries(ctx, 50)
	if err == nil {
		for _, n := range items {
			if err := enq.Enqueue(ctx, n.Channel, n.Priority, n.ID); err != nil {
				continue
			}
			_ = repo.MarkQueuedAfterRetry(ctx, n.ID)
			realtime.PublishUpdate(ctx, rds, realtime.UpdateMessage{NotificationID: n.ID, Status: "QUEUED", UpdatedAt: time.Now().UTC(), Channel: n.Channel, Priority: n.Priority})
		}
	}

	// 2) Enqueue due scheduled
	due, err := repo.ClaimDueScheduled(ctx, 200)
	if err == nil {
		for _, x := range due {
			if err := enq.Enqueue(ctx, x.Channel, x.Priority, x.ID); err != nil {
				_ = repo.MarkFailed(ctx, x.ID)
				realtime.PublishUpdate(ctx, rds, realtime.UpdateMessage{NotificationID: x.ID, Status: "FAILED", UpdatedAt: time.Now().UTC(), Channel: x.Channel, Priority: x.Priority})
				continue
			}
			realtime.PublishUpdate(ctx, rds, realtime.UpdateMessage{NotificationID: x.ID, Status: "QUEUED", UpdatedAt: time.Now().UTC(), Channel: x.Channel, Priority: x.Priority})
		}
	}

	// 3) Recover stuck processing
	stuck, err := repo.ListStuckProcessing(ctx, stuckAfter, 50)
	if err != nil {
		return err
	}
	for _, n := range stuck {
		if n.AttemptCount >= n.MaxAttempts {
			_ = repo.FailProcessing(ctx, n.ID)
			continue
		}
		_ = repo.RecoverProcessingToPending(ctx, n.ID)
	}

	return nil
}
