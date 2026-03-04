package store

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

type Notification struct {
	ID            string
	Recipient     string
	Channel       string
	Content       string
	Priority      string
	Status        string
	CorrelationID string
	TraceParent   *string
	CreatedAt     time.Time
	UpdatedAt     time.Time
	AttemptCount  int
	MaxAttempts   int
	NextRetryAt   *time.Time
}

type Attempt struct {
	AttemptNo      int
	ResponseStatus *int
	Error          *string
	LatencyMs      *int
	CreatedAt      time.Time
}

type ListNotificationsFilter struct {
	Status  *string
	Channel *string
	From    *time.Time
	To      *time.Time
	Page    int
	Limit   int
}

type BatchSummary struct {
	BatchID        string
	RequestedCount int
	CreatedAt      time.Time

	Total      int
	Pending    int
	Queued     int
	Processing int
	Sent       int
	Failed     int
	Canceled   int
	Scheduled  int
}

type ListByBatchFilter struct {
	BatchID string
	Page    int
	Limit   int
}

type DueScheduledNotification struct {
	ID       string
	Channel  string
	Priority string
}

type MetricsWindow struct {
	Sent         int
	Failed       int
	AvgLatencyMs int
}

type NotificationRepo struct {
	pg *Postgres
}

func NewNotificationRepo(pg *Postgres) *NotificationRepo {
	return &NotificationRepo{pg: pg}
}

// tiny helper to avoid importing strconv everywhere in this file
func itoa(n int) string {
	// fast enough for our usage
	return fmt.Sprintf("%d", n)
}

func (r *NotificationRepo) Create(ctx context.Context, n *Notification) error {
	const q = `
INSERT INTO notifications (recipient, channel, content, priority, status, trace_parent)
VALUES ($1, $2, $3, $4, $5, $6)
RETURNING id, status, correlation_id, trace_parent, attempt_count, max_attempts, created_at, updated_at;
`
	row := r.pg.Pool.QueryRow(ctx, q, n.Recipient, n.Channel, n.Content, n.Priority, n.Status, n.TraceParent)
	return row.Scan(&n.ID, &n.Status, &n.CorrelationID, &n.TraceParent, &n.AttemptCount, &n.MaxAttempts, &n.CreatedAt, &n.UpdatedAt)
}

func (r *NotificationRepo) SetStatusQueued(ctx context.Context, id string) error {
	const q = `UPDATE notifications SET status='QUEUED' WHERE id=$1;`
	_, err := r.pg.Pool.Exec(ctx, q, id)
	return err
}

func (r *NotificationRepo) GetByID(ctx context.Context, id string) (*Notification, error) {
	const q = `
SELECT id, recipient, channel, content, priority, status, correlation_id, trace_parent, attempt_count, max_attempts, created_at, updated_at
FROM notifications
WHERE id=$1;
`
	var n Notification
	err := r.pg.Pool.QueryRow(ctx, q, id).Scan(
		&n.ID,
		&n.Recipient,
		&n.Channel,
		&n.Content,
		&n.Priority,
		&n.Status,
		&n.CorrelationID,
		&n.TraceParent,
		&n.AttemptCount,
		&n.MaxAttempts,
		&n.CreatedAt,
		&n.UpdatedAt,
	)
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	return &n, nil
}

func (r *NotificationRepo) GetByIdempotencyKey(ctx context.Context, key string) (*Notification, error) {
	const q = `
SELECT id, recipient, channel, content, priority, status, correlation_id, trace_parent, created_at, updated_at
FROM notifications
WHERE idempotency_key = $1;
`
	var n Notification
	err := r.pg.Pool.QueryRow(ctx, q, key).Scan(
		&n.ID, &n.Recipient, &n.Channel, &n.Content, &n.Priority, &n.Status, &n.CorrelationID, &n.TraceParent, &n.CreatedAt, &n.UpdatedAt,
	)
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	return &n, nil
}

// CreateWithIdempotency inserts the row only if idempotency_key doesn't exist.
// Returns (created=true) when a new row was inserted, otherwise created=false and returns existing row.
func (r *NotificationRepo) CreateWithIdempotency(ctx context.Context, key string, n *Notification) (created bool, err error) {
	const q = `
INSERT INTO notifications (recipient, channel, content, priority, status, idempotency_key, trace_parent)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (idempotency_key) DO NOTHING
RETURNING id, status, correlation_id, trace_parent, created_at, updated_at;
`
	row := r.pg.Pool.QueryRow(ctx, q, n.Recipient, n.Channel, n.Content, n.Priority, n.Status, key, n.TraceParent)
	scanErr := row.Scan(&n.ID, &n.Status, &n.CorrelationID, &n.TraceParent, &n.CreatedAt, &n.UpdatedAt)
	if scanErr == nil {
		return true, nil
	}

	// If DO NOTHING happened, Scan will error because there's no row.
	// In that case, fetch the existing row.
	existing, gerr := r.GetByIdempotencyKey(ctx, key)
	if gerr != nil {
		return false, gerr
	}
	if existing == nil {
		// unexpected
		return false, scanErr
	}
	*n = *existing
	return false, nil
}

func (r *NotificationRepo) ClaimForProcessing(ctx context.Context, id string) (*Notification, bool, error) {
	// Only move to PROCESSING if currently QUEUED
	const q = `
UPDATE notifications
SET status='PROCESSING'
WHERE id=$1 AND status IN ('QUEUED','PENDING')
RETURNING id, recipient, channel, content, priority, status, correlation_id, trace_parent, attempt_count, max_attempts, created_at, updated_at;
`
	var n Notification
	err := r.pg.Pool.QueryRow(ctx, q, id).Scan(
		&n.ID,
		&n.Recipient,
		&n.Channel,
		&n.Content,
		&n.Priority,
		&n.Status,
		&n.CorrelationID,
		&n.TraceParent,
		&n.AttemptCount,
		&n.MaxAttempts,
		&n.CreatedAt,
		&n.UpdatedAt,
	)
	if err != nil {
		if err == pgx.ErrNoRows {
			// Not claimed (maybe already processing/sent/canceled)
			return nil, false, nil
		}
		return nil, false, err
	}
	return &n, true, nil
}

func (r *NotificationRepo) MarkSent(ctx context.Context, id string, providerMessageID string) error {
	const q = `
UPDATE notifications
SET status='SENT', provider_message_id=$2
WHERE id=$1;
`
	_, err := r.pg.Pool.Exec(ctx, q, id, providerMessageID)
	return err
}

func (r *NotificationRepo) MarkFailed(ctx context.Context, id string) error {
	const q = `UPDATE notifications SET status='FAILED' WHERE id=$1;`
	_, err := r.pg.Pool.Exec(ctx, q, id)
	return err
}

func (r *NotificationRepo) AddAttempt(ctx context.Context, id string, attemptNo int, reqPayload any, respStatus *int, respBody *string, errText *string, latencyMs *int) error {
	const q = `
INSERT INTO notification_attempts (notification_id, attempt_no, request_payload, response_status, response_body, error, latency_ms)
VALUES ($1, $2, $3::jsonb, $4, $5, $6, $7);
`
	b, _ := json.Marshal(reqPayload)

	_, err := r.pg.Pool.Exec(ctx, q, id, attemptNo, string(b), respStatus, respBody, errText, latencyMs)
	return err
}

func (r *NotificationRepo) MarkSentWithAttempt(ctx context.Context, id string, attemptCount int, providerMessageID string) error {
	const q = `
UPDATE notifications
SET status='SENT', provider_message_id=$3, attempt_count=$2, next_retry_at=NULL
WHERE id=$1;
`
	_, err := r.pg.Pool.Exec(ctx, q, id, attemptCount, providerMessageID)
	return err
}

func (r *NotificationRepo) MarkFailedWithAttempt(ctx context.Context, id string, attemptCount int) error {
	const q = `
UPDATE notifications
SET status='FAILED', attempt_count=$2, next_retry_at=NULL
WHERE id=$1;
`
	_, err := r.pg.Pool.Exec(ctx, q, id, attemptCount)
	return err
}

func (r *NotificationRepo) ScheduleRetry(ctx context.Context, id string, attemptCount int, nextRetryAt time.Time) error {
	const q = `
UPDATE notifications
SET status='PENDING', attempt_count=$2, next_retry_at=$3
WHERE id=$1;
`
	_, err := r.pg.Pool.Exec(ctx, q, id, attemptCount, nextRetryAt)
	return err
}

func (r *NotificationRepo) ListDueRetries(ctx context.Context, limit int) ([]Notification, error) {
	const q = `
SELECT id, channel, priority
FROM notifications
WHERE status='PENDING'
  AND next_retry_at IS NOT NULL
  AND next_retry_at <= NOW()
ORDER BY next_retry_at ASC
LIMIT $1;
`
	rows, err := r.pg.Pool.Query(ctx, q, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Notification
	for rows.Next() {
		var n Notification
		if err := rows.Scan(&n.ID, &n.Channel, &n.Priority); err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

func (r *NotificationRepo) MarkQueuedAfterRetry(ctx context.Context, id string) error {
	const q = `
UPDATE notifications
SET status='QUEUED', next_retry_at=NULL
WHERE id=$1;
`
	_, err := r.pg.Pool.Exec(ctx, q, id)
	return err
}

func (r *NotificationRepo) ListStuckProcessing(ctx context.Context, olderThan time.Duration, limit int) ([]Notification, error) {
	const q = `
SELECT id, attempt_count, max_attempts
FROM notifications
WHERE status='PROCESSING'
  AND updated_at <= NOW() - ($1::interval)
ORDER BY updated_at ASC
LIMIT $2;
`
	// postgres interval expects string like '30 seconds'
	intervalStr := fmt.Sprintf("%d seconds", int(olderThan.Seconds()))

	rows, err := r.pg.Pool.Query(ctx, q, intervalStr, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Notification
	for rows.Next() {
		var n Notification
		if err := rows.Scan(&n.ID, &n.AttemptCount, &n.MaxAttempts); err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

func (r *NotificationRepo) RecoverProcessingToPending(ctx context.Context, id string) error {
	const q = `
UPDATE notifications
SET status='PENDING', next_retry_at=NOW()
WHERE id=$1 AND status='PROCESSING';
`
	_, err := r.pg.Pool.Exec(ctx, q, id)
	return err
}

func (r *NotificationRepo) FailProcessing(ctx context.Context, id string) error {
	const q = `
UPDATE notifications
SET status='FAILED', next_retry_at=NULL
WHERE id=$1 AND status='PROCESSING';
`
	_, err := r.pg.Pool.Exec(ctx, q, id)
	return err
}

func (r *NotificationRepo) ListAttempts(ctx context.Context, notificationID string) ([]Attempt, error) {
	const q = `
SELECT attempt_no, response_status, error, latency_ms, created_at
FROM notification_attempts
WHERE notification_id=$1
ORDER BY attempt_no ASC;
`
	rows, err := r.pg.Pool.Query(ctx, q, notificationID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Attempt
	for rows.Next() {
		var a Attempt
		if err := rows.Scan(&a.AttemptNo, &a.ResponseStatus, &a.Error, &a.LatencyMs, &a.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (r *NotificationRepo) ListNotifications(ctx context.Context, f ListNotificationsFilter) (items []Notification, total int, err error) {
	// defaults
	if f.Page <= 0 {
		f.Page = 1
	}
	if f.Limit <= 0 {
		f.Limit = 20
	}
	if f.Limit > 200 {
		f.Limit = 200
	}
	offset := (f.Page - 1) * f.Limit

	// dynamic WHERE
	where := "WHERE 1=1"
	args := []any{}
	argN := 1

	if f.Status != nil && *f.Status != "" {
		where += " AND status=$" + itoa(argN)
		args = append(args, *f.Status)
		argN++
	}
	if f.Channel != nil && *f.Channel != "" {
		where += " AND channel=$" + itoa(argN)
		args = append(args, *f.Channel)
		argN++
	}
	if f.From != nil {
		where += " AND created_at >= $" + itoa(argN)
		args = append(args, *f.From)
		argN++
	}
	if f.To != nil {
		where += " AND created_at <= $" + itoa(argN)
		args = append(args, *f.To)
		argN++
	}

	// 1) total count
	{
		qCount := "SELECT COUNT(*) FROM notifications " + where
		if err := r.pg.Pool.QueryRow(ctx, qCount, args...).Scan(&total); err != nil {
			return nil, 0, err
		}
	}

	// 2) list page
	q := `
SELECT id, recipient, channel, content, priority, status, correlation_id,
       attempt_count, max_attempts, next_retry_at, created_at, updated_at
FROM notifications
` + where + `
ORDER BY created_at DESC
LIMIT $` + itoa(argN) + ` OFFSET $` + itoa(argN+1) + `;
`

	args = append(args, f.Limit, offset)

	rows, err := r.pg.Pool.Query(ctx, q, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	for rows.Next() {
		var n Notification
		if err := rows.Scan(
			&n.ID,
			&n.Recipient,
			&n.Channel,
			&n.Content,
			&n.Priority,
			&n.Status,
			&n.CorrelationID,
			&n.AttemptCount,
			&n.MaxAttempts,
			&n.NextRetryAt,
			&n.CreatedAt,
			&n.UpdatedAt,
		); err != nil {
			return nil, 0, err
		}
		items = append(items, n)
	}

	if err := rows.Err(); err != nil {
		return nil, 0, err
	}

	return items, total, nil
}

// CancelIfPendingOrQueued sets status=CANCELED only if current status is PENDING or QUEUED.
// Returns:
// - canceled=true if updated to CANCELED
// - exists=false if notification not found
// - currentStatus filled when exists=true (either "CANCELED" after cancel, or existing non-cancelable status)
func (r *NotificationRepo) CancelIfPendingOrQueued(ctx context.Context, id string) (canceled bool, exists bool, currentStatus string, err error) {
	const qCancel = `
UPDATE notifications
SET status='CANCELED'
WHERE id=$1 AND status IN ('PENDING','QUEUED')
RETURNING status;
`
	var st string
	row := r.pg.Pool.QueryRow(ctx, qCancel, id)
	scanErr := row.Scan(&st)
	if scanErr == nil {
		return true, true, st, nil
	}
	if scanErr != pgx.ErrNoRows {
		return false, false, "", scanErr
	}

	// Not canceled. Determine if not found or non-cancelable.
	const qStatus = `SELECT status FROM notifications WHERE id=$1;`
	row2 := r.pg.Pool.QueryRow(ctx, qStatus, id)
	if err2 := row2.Scan(&st); err2 != nil {
		if err2 == pgx.ErrNoRows {
			return false, false, "", nil
		}
		return false, false, "", err2
	}
	return false, true, st, nil
}

// CreateBatchWithIdempotency creates a batch row with (idempotency_key) if not exists.
// Returns (created=true) when new batch inserted; otherwise created=false and returns existing batch id.
func (r *NotificationRepo) CreateBatchWithIdempotency(ctx context.Context, key string, requestedCount int) (batchID string, created bool, err error) {
	const q = `
INSERT INTO notification_batches (idempotency_key, requested_count)
VALUES ($1, $2)
ON CONFLICT (idempotency_key) DO NOTHING
RETURNING id;
`
	var id string
	row := r.pg.Pool.QueryRow(ctx, q, key, requestedCount)
	scanErr := row.Scan(&id)
	if scanErr == nil {
		return id, true, nil
	}
	if scanErr != pgx.ErrNoRows {
		return "", false, scanErr
	}

	// conflict: fetch existing batch
	const q2 = `SELECT id FROM notification_batches WHERE idempotency_key=$1;`
	row2 := r.pg.Pool.QueryRow(ctx, q2, key)
	if err2 := row2.Scan(&id); err2 != nil {
		if err2 == pgx.ErrNoRows {
			return "", false, scanErr
		}
		return "", false, err2
	}
	return id, false, nil
}

func (r *NotificationRepo) CreateBatch(ctx context.Context, requestedCount int) (batchID string, err error) {
	const q = `
INSERT INTO notification_batches (requested_count)
VALUES ($1)
RETURNING id;
`
	var id string
	if err := r.pg.Pool.QueryRow(ctx, q, requestedCount).Scan(&id); err != nil {
		return "", err
	}
	return id, nil
}

func (r *NotificationRepo) CreateNotificationsForBatch(ctx context.Context, batchID string, items []*Notification) error {
	tx, err := r.pg.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	const q = `
INSERT INTO notifications (batch_id, recipient, channel, content, priority, status, trace_parent)
VALUES ($1, $2, $3, $4, $5, $6, $7)
RETURNING id, status, correlation_id, trace_parent, attempt_count, max_attempts, created_at, updated_at;
`
	for _, n := range items {
		if err := tx.QueryRow(ctx, q, batchID, n.Recipient, n.Channel, n.Content, n.Priority, n.Status, n.TraceParent).
			Scan(&n.ID, &n.Status, &n.CorrelationID, &n.TraceParent, &n.AttemptCount, &n.MaxAttempts, &n.CreatedAt, &n.UpdatedAt); err != nil {
			return err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return err
	}
	return nil
}

func (r *NotificationRepo) ListNotificationIDsByBatch(ctx context.Context, batchID string) ([]string, error) {
	const q = `
SELECT id
FROM notifications
WHERE batch_id=$1
ORDER BY created_at ASC;
`
	rows, err := r.pg.Pool.Query(ctx, q, batchID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func (r *NotificationRepo) GetBatchSummary(ctx context.Context, batchID string) (*BatchSummary, error) {
	const qBatch = `
SELECT id, requested_count, created_at
FROM notification_batches
WHERE id=$1;
`
	var id string
	var requested int
	var createdAt time.Time

	if err := r.pg.Pool.QueryRow(ctx, qBatch, batchID).Scan(&id, &requested, &createdAt); err != nil {
		if err == pgx.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}

	// Status breakdown
	const qCounts = `
SELECT status, COUNT(*)::int
FROM notifications
WHERE batch_id=$1
GROUP BY status;
`
	rows, err := r.pg.Pool.Query(ctx, qCounts, batchID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	s := &BatchSummary{
		BatchID:        id,
		RequestedCount: requested,
		CreatedAt:      createdAt,
	}

	for rows.Next() {
		var st string
		var cnt int
		if err := rows.Scan(&st, &cnt); err != nil {
			return nil, err
		}
		s.Total += cnt
		switch strings.ToUpper(st) {
		case "PENDING":
			s.Pending = cnt
		case "QUEUED":
			s.Queued = cnt
		case "PROCESSING":
			s.Processing = cnt
		case "SENT":
			s.Sent = cnt
		case "FAILED":
			s.Failed = cnt
		case "CANCELED":
			s.Canceled = cnt
		case "SCHEDULED":
			s.Scheduled = cnt
		}
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return s, nil
}

func (r *NotificationRepo) ListNotificationsByBatch(ctx context.Context, f ListByBatchFilter) (items []Notification, total int, err error) {
	if f.Page <= 0 {
		f.Page = 1
	}
	if f.Limit <= 0 {
		f.Limit = 20
	}
	if f.Limit > 200 {
		f.Limit = 200
	}
	offset := (f.Page - 1) * f.Limit

	const qTotal = `SELECT COUNT(*)::int FROM notifications WHERE batch_id=$1;`
	if err := r.pg.Pool.QueryRow(ctx, qTotal, f.BatchID).Scan(&total); err != nil {
		return nil, 0, err
	}

	const q = `
SELECT id, recipient, channel, priority, status, attempt_count, max_attempts, next_retry_at, correlation_id, created_at, updated_at
FROM notifications
WHERE batch_id=$1
ORDER BY created_at ASC
LIMIT $2 OFFSET $3;
`
	rows, err := r.pg.Pool.Query(ctx, q, f.BatchID, f.Limit, offset)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	for rows.Next() {
		var n Notification
		if err := rows.Scan(
			&n.ID,
			&n.Recipient,
			&n.Channel,
			&n.Priority,
			&n.Status,
			&n.AttemptCount,
			&n.MaxAttempts,
			&n.NextRetryAt,
			&n.CorrelationID,
			&n.CreatedAt,
			&n.UpdatedAt,
		); err != nil {
			return nil, 0, err
		}
		items = append(items, n)
	}

	if err := rows.Err(); err != nil {
		return nil, 0, err
	}

	return items, total, nil
}

func (r *NotificationRepo) MarkScheduled(ctx context.Context, id string, scheduledAt time.Time) error {
	const q = `
UPDATE notifications
SET status='SCHEDULED', scheduled_at=$2, updated_at=NOW()
WHERE id=$1;
`
	_, err := r.pg.Pool.Exec(ctx, q, id, scheduledAt)
	return err
}

func (r *NotificationRepo) ClaimDueScheduled(ctx context.Context, limit int) ([]DueScheduledNotification, error) {
	if limit <= 0 {
		limit = 200
	}
	const q = `
WITH due AS (
  SELECT id
  FROM notifications
  WHERE status='SCHEDULED'
    AND scheduled_at IS NOT NULL
    AND scheduled_at <= NOW()
  ORDER BY scheduled_at ASC
  LIMIT $1
  FOR UPDATE SKIP LOCKED
)
UPDATE notifications n
SET status='QUEUED', updated_at=NOW()
FROM due
WHERE n.id = due.id
RETURNING n.id, n.channel, n.priority;
`
	rows, err := r.pg.Pool.Query(ctx, q, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []DueScheduledNotification
	for rows.Next() {
		var x DueScheduledNotification
		if err := rows.Scan(&x.ID, &x.Channel, &x.Priority); err != nil {
			return nil, err
		}
		out = append(out, x)
	}
	return out, rows.Err()
}

func (r *NotificationRepo) CountResultsSince(ctx context.Context, since time.Time) (sent int, failed int, err error) {
	const q = `
SELECT
  COALESCE(SUM(CASE WHEN status='SENT' THEN 1 ELSE 0 END),0)::int AS sent,
  COALESCE(SUM(CASE WHEN status='FAILED' THEN 1 ELSE 0 END),0)::int AS failed
FROM notifications
WHERE updated_at >= $1;
`
	if err := r.pg.Pool.QueryRow(ctx, q, since).Scan(&sent, &failed); err != nil {
		return 0, 0, err
	}
	return sent, failed, nil
}

func (r *NotificationRepo) AvgLatencySince(ctx context.Context, since time.Time) (avgMs int, err error) {
	const q = `
SELECT COALESCE(AVG(latency_ms),0)::int
FROM notification_attempts
WHERE created_at >= $1 AND latency_ms IS NOT NULL;
`
	if err := r.pg.Pool.QueryRow(ctx, q, since).Scan(&avgMs); err != nil {
		return 0, err
	}
	return avgMs, nil
}
