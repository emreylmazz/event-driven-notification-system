package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Kite1717/event-driven-notification-system/internal/config"
	"github.com/Kite1717/event-driven-notification-system/internal/observability"
	"github.com/Kite1717/event-driven-notification-system/internal/provider"
	"github.com/Kite1717/event-driven-notification-system/internal/queue"
	"github.com/Kite1717/event-driven-notification-system/internal/realtime"
	"github.com/Kite1717/event-driven-notification-system/internal/store"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

func publishScheduledUpdate(ctx context.Context, rds *queue.Redis, id string, attemptCount int, next time.Time) {
	realtime.PublishUpdate(ctx, rds, realtime.UpdateMessage{
		NotificationID: id,
		Status:         "SCHEDULED",
		AttemptCount:   attemptCount,
		NextRetryAt:    &next,
		UpdatedAt:      time.Now().UTC(),
	})
}

func publishTerminalUpdate(ctx context.Context, rds *queue.Redis, id string, status string, attemptCount int) {
	realtime.PublishUpdate(ctx, rds, realtime.UpdateMessage{
		NotificationID: id,
		Status:         status,
		AttemptCount:   attemptCount,
		UpdatedAt:      time.Now().UTC(),
	})
}

func publishUpdate(ctx context.Context, rds *queue.Redis, n *store.Notification) {
	if n == nil {
		return
	}

	realtime.PublishUpdate(ctx, rds, realtime.UpdateMessage{
		NotificationID: n.ID,
		Status:         n.Status,
		AttemptCount:   n.AttemptCount,
		NextRetryAt:    n.NextRetryAt,
		UpdatedAt:      time.Now().UTC(),
		CorrelationID:  n.CorrelationID,
		Channel:        n.Channel,
		Priority:       n.Priority,
	})
}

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

	if cfg.WebhookURL == "" {
		logger.Error("WEBHOOK_URL is required for worker")
		os.Exit(1)
	}
	prov := provider.NewWebhookClientWithLogger(cfg.WebhookURL, logger)

	repo := store.NewNotificationRepo(pg)
	deq := queue.NewDequeuer(rds)
	rl := queue.NewRateLimiter(rds)

	logger.Info("worker starting")

	// channels we support
	channels := []string{"SMS", "EMAIL", "PUSH"}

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
					if ctx.Err() != nil {
						return
					}
					logger.Error("dequeue failed", "err", err, "channel", channel)
					time.Sleep(250 * time.Millisecond)
					continue
				}

				// claim + set PROCESSING atomically
				n, claimed, err := repo.ClaimForProcessing(ctx, id)
				if err != nil {
					logger.Error("claim failed", "err", err, "id", id, "from", fromKey)
					continue
				}
				if !claimed {
					logger.Info("not claimed (skipping)", "id", id, "from", fromKey, "channel", channel)
					continue
				}

				// Run the processing in its own scope so span.End() always executes per iteration.
				func() {
					// Build a parent trace context from the request that created this notification.
					procCtx := ctx
					if n != nil && n.TraceParent != nil {
						procCtx = observability.ExtractContextFromTraceParent(procCtx, *n.TraceParent)
					}
					procCtx, span := observability.Tracer().Start(
						procCtx,
						"worker.process",
						trace.WithAttributes(
							attribute.String("notification.id", n.ID),
							attribute.String("notification.channel", n.Channel),
							attribute.String("notification.priority", n.Priority),
							attribute.String("correlation_id", n.CorrelationID),
							attribute.String("queue.from", fromKey),
						),
					)

					defer span.End()

					publishUpdate(procCtx, rds, n)

					logger.Info("claimed notification",
						"id", n.ID,
						"channel", n.Channel,
						"priority", n.Priority,
						"status", n.Status, // PROCESSING
						"correlationId", n.CorrelationID,
						"from", fromKey,
					)

					limit := rateLimitFor(cfg, n.Channel)
					allowed, err := rl.AllowPerSecond(procCtx, n.Channel, limit)
					if err != nil {
						logger.Error("rate limiter error", "err", err, "channel", n.Channel, "id", n.ID)
						// retry schedule (1s)
						next := time.Now().UTC().Add(1 * time.Second)
						_ = repo.ScheduleRetry(procCtx, n.ID, n.AttemptCount, next) // leave it without increasing attempt_count.
						span.SetStatus(codes.Error, "rate_limiter_error")
						return
					}
					if !allowed {
						// rate limited => re-queue later (attempt without increasing)
						next := time.Now().UTC().Add(1 * time.Second)
						if err := repo.ScheduleRetry(procCtx, n.ID, n.AttemptCount, next); err != nil {
							logger.Error("schedule retry (rate limited) failed", "err", err, "id", n.ID)
						}
						publishScheduledUpdate(procCtx, rds, n.ID, n.AttemptCount, next)
						logger.Info("rate limited, retry scheduled", "id", n.ID, "channel", n.Channel, "retryAt", next.Format(time.RFC3339))
						return
					}

					attemptNo := n.AttemptCount + 1

					start := time.Now()
					status, raw, parsed, sendErr := prov.Send(procCtx, provider.SendRequest{
						To:      n.Recipient,
						Channel: n.Channel,
						Content: n.Content,
					})
					lat := int(time.Since(start).Milliseconds())
					rawStr := string(raw)

					reqPayload := map[string]any{
						"to":      n.Recipient,
						"channel": n.Channel,
						"content": n.Content,
					}

					statusPtr := &status
					bodyPtr := &rawStr
					latPtr := &lat

					if sendErr != nil {
						e := sendErr.Error()
						errPtr := &e

						span.RecordError(sendErr)
						span.SetStatus(codes.Error, "provider_error")

						if err := repo.AddAttempt(procCtx, n.ID, attemptNo, reqPayload, statusPtr, bodyPtr, errPtr, latPtr); err != nil {
							logger.Error("add attempt failed", "err", err, "id", n.ID)
						}

						retryable := isRetryable(status, sendErr)

						if attemptNo >= n.MaxAttempts || !retryable {
							if err := repo.MarkFailedWithAttempt(procCtx, n.ID, attemptNo); err != nil {
								logger.Error("mark failed db error", "err", err, "id", n.ID)
							} else {
								publishTerminalUpdate(procCtx, rds, n.ID, "FAILED", attemptNo)
							}
							logger.Error("notification failed",
								"id", n.ID,
								"attempt", attemptNo,
								"maxAttempts", n.MaxAttempts,
								"providerStatus", status,
								"retryable", retryable,
								"err", sendErr,
							)
							return
						}

						delay := backoffDelay(attemptNo)
						next := time.Now().UTC().Add(delay)

						if err := repo.ScheduleRetry(procCtx, n.ID, attemptNo, next); err != nil {
							logger.Error("schedule retry db error", "err", err, "id", n.ID)
						}
						publishScheduledUpdate(procCtx, rds, n.ID, attemptNo, next)

						logger.Error("provider send failed, retry scheduled",
							"id", n.ID,
							"attempt", attemptNo,
							"maxAttempts", n.MaxAttempts,
							"providerStatus", status,
							"retryAt", next.Format(time.RFC3339),
							"err", sendErr,
						)
						return
					}

					// success
					providerMsgID := ""
					if parsed != nil {
						providerMsgID = parsed.MessageID
					}

					if err := repo.AddAttempt(procCtx, n.ID, attemptNo, reqPayload, statusPtr, bodyPtr, nil, latPtr); err != nil {
						logger.Error("add attempt failed", "err", err, "id", n.ID)
					}
					if err := repo.MarkSentWithAttempt(procCtx, n.ID, attemptNo, providerMsgID); err != nil {
						logger.Error("mark sent db error", "err", err, "id", n.ID)
					} else {
						publishTerminalUpdate(procCtx, rds, n.ID, "SENT", attemptNo)
					}

					logger.Info("notification sent",
						"id", n.ID,
						"attempt", attemptNo,
						"providerMessageId", providerMsgID,
						"providerStatus", status,
						"latencyMs", lat,
					)
				}()
			}
		}()
	}

	<-ctx.Done()
	logger.Info("worker stopped")
}

func isRetryable(status int, sendErr error) bool {
	if sendErr == nil {
		return false
	}
	if status == 0 {
		return true // network/dial errors
	}
	if status == 429 {
		return true
	}
	if status >= 500 {
		return true
	}
	return false
}

func backoffDelay(attemptNo int) time.Duration {
	// 1s,2s,4s,... cap 5m
	d := time.Second << (attemptNo - 1)
	if d > 5*time.Minute {
		d = 5 * time.Minute
	}
	// jitter 0-250ms
	j := time.Duration(time.Now().UnixNano()%250) * time.Millisecond
	return d + j
}

func rateLimitFor(cfg config.Config, channel string) int {
	switch channel {
	case "SMS":
		return cfg.SMSRatePerSec
	case "EMAIL":
		return cfg.EmailRatePerSec
	case "PUSH":
		return cfg.PushRatePerSec
	default:
		return 0
	}
}
