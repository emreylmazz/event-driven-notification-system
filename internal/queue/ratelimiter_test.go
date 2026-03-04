package queue

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
)

func TestRateLimiter_AllowPerSecond(t *testing.T) {
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("miniredis run: %v", err)
	}
	defer mr.Close()

	r, err := NewRedis("redis://" + mr.Addr() + "/0")
	if err != nil {
		t.Fatalf("NewRedis: %v", err)
	}
	defer func() {
		if err := r.Close(); err != nil {
			t.Fatalf("close redis client: %v", err)
		}
	}()

	lim := NewRateLimiter(r)
	ctx := context.Background()

	limit := 3

	// Allow the same duration 3 times
	for i := 0; i < limit; i++ {
		ok, err := lim.AllowPerSecond(ctx, "SMS", limit)
		if err != nil {
			t.Fatalf("AllowPerSecond err: %v", err)
		}
		if !ok {
			t.Fatalf("expected ok=true at i=%d", i)
		}
	}

	// The 4th attempt should be a block
	ok, err := lim.AllowPerSecond(ctx, "SMS", limit)
	if err != nil {
		t.Fatalf("AllowPerSecond err: %v", err)
	}
	if ok {
		t.Fatalf("expected ok=false when exceeding limit")
	}

	// Allow again after 1 second
	time.Sleep(1100 * time.Millisecond)

	ok, err = lim.AllowPerSecond(ctx, "SMS", limit)
	if err != nil {
		t.Fatalf("AllowPerSecond err: %v", err)
	}
	if !ok {
		t.Fatalf("expected ok=true after window reset")
	}
}
