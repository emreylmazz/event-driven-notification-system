package store

import (
	"context"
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
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

type NotificationRepo struct {
	pg *Postgres
}

func NewNotificationRepo(pg *Postgres) *NotificationRepo {
	return &NotificationRepo{pg: pg}
}

func (r *NotificationRepo) Create(ctx context.Context, n *Notification) error {
	const q = `
INSERT INTO notifications (recipient, channel, content, priority, status)
VALUES ($1, $2, $3, $4, $5)
RETURNING id, status, correlation_id, created_at, updated_at;
`
	row := r.pg.Pool.QueryRow(ctx, q, n.Recipient, n.Channel, n.Content, n.Priority, n.Status)
	return row.Scan(&n.ID, &n.Status, &n.CorrelationID, &n.CreatedAt, &n.UpdatedAt)
}

func (r *NotificationRepo) SetStatusQueued(ctx context.Context, id string) error {
	const q = `UPDATE notifications SET status='QUEUED' WHERE id=$1;`
	_, err := r.pg.Pool.Exec(ctx, q, id)
	return err
}

func (r *NotificationRepo) GetByID(ctx context.Context, id string) (*Notification, error) {
	const q = `
SELECT id, recipient, channel, content, priority, status, correlation_id, created_at, updated_at
FROM notifications
WHERE id=$1;
`
	var n Notification
	err := r.pg.Pool.QueryRow(ctx, q, id).Scan(
		&n.ID, &n.Recipient, &n.Channel, &n.Content, &n.Priority, &n.Status, &n.CorrelationID, &n.CreatedAt, &n.UpdatedAt,
	)
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	return &n, nil
}
