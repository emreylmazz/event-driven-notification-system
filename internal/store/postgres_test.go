package store

import (
	"context"
	"testing"
)

func TestNewPostgres_InvalidDSN(t *testing.T) {
	_, err := NewPostgres(context.Background(), "not-a-dsn")
	if err == nil {
		t.Fatalf("expected error for invalid dsn")
	}
}
