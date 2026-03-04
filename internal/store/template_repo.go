package store

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"time"
)

type TemplateRepo struct {
	pg *Postgres
}

func NewTemplateRepo(pg *Postgres) *TemplateRepo {
	return &TemplateRepo{pg: pg}
}

func newID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func (r *TemplateRepo) Create(ctx context.Context, name, body string) (*Template, error) {
	id := newID()
	now := time.Now().UTC()

	_, err := r.pg.Pool.Exec(ctx, `
		INSERT INTO templates (id, name, body, created_at, updated_at)
		VALUES ($1,$2,$3,$4,$5)
	`, id, name, body, now, now)
	if err != nil {
		return nil, err
	}

	return &Template{
		ID:        id,
		Name:      name,
		Body:      body,
		CreatedAt: now,
		UpdatedAt: now,
	}, nil
}

func (r *TemplateRepo) GetByID(ctx context.Context, id string) (*Template, error) {
	row := r.pg.Pool.QueryRow(ctx, `
		SELECT id, name, body, created_at, updated_at
		FROM templates
		WHERE id = $1
	`, id)

	var t Template
	if err := row.Scan(&t.ID, &t.Name, &t.Body, &t.CreatedAt, &t.UpdatedAt); err != nil {
		if isNoRows(err) {
			return nil, nil
		}
		return nil, err
	}
	return &t, nil
}
