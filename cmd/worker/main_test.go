package main

import (
	"errors"
	"testing"
	"time"

	"github.com/Kite1717/event-driven-notification-system/internal/config"
)

func TestIsRetryable_StatusZeroNetworkError(t *testing.T) {
	if !isRetryable(0, errors.New("dial tcp: timeout")) {
		t.Fatalf("expected retryable for status=0 with error")
	}
}

func TestIsRetryable_429(t *testing.T) {
	if !isRetryable(429, errors.New("too many requests")) {
		t.Fatalf("expected retryable for 429")
	}
}

func TestIsRetryable_5xx(t *testing.T) {
	if !isRetryable(500, errors.New("server error")) {
		t.Fatalf("expected retryable for 500")
	}
	if !isRetryable(503, errors.New("unavailable")) {
		t.Fatalf("expected retryable for 503")
	}
}

func TestIsRetryable_4xxNot429(t *testing.T) {
	if isRetryable(400, errors.New("bad request")) {
		t.Fatalf("expected not retryable for 400")
	}
	if isRetryable(404, errors.New("not found")) {
		t.Fatalf("expected not retryable for 404")
	}
}

func TestIsRetryable_NoError(t *testing.T) {
	if isRetryable(0, nil) {
		t.Fatalf("expected not retryable when err is nil")
	}
	if isRetryable(500, nil) {
		t.Fatalf("expected not retryable when err is nil")
	}
}

func TestBackoffDelay_CapsAt5Minutes(t *testing.T) {
	d := backoffDelay(30) // huge attempt => should cap
	if d < 5*time.Minute {
		t.Fatalf("expected >= 5m, got %v", d)
	}
	if d > 5*time.Minute+250*time.Millisecond {
		t.Fatalf("expected <= 5m+250ms, got %v", d)
	}
}

func TestBackoffDelay_GrowsExponentially(t *testing.T) {
	d1 := backoffDelay(1)
	d2 := backoffDelay(2)
	d3 := backoffDelay(3)

	if d1 < 1*time.Second || d1 > 1*time.Second+250*time.Millisecond {
		t.Fatalf("attempt1 expected 1s..1s250ms, got %v", d1)
	}
	if d2 < 2*time.Second || d2 > 2*time.Second+250*time.Millisecond {
		t.Fatalf("attempt2 expected 2s..2s250ms, got %v", d2)
	}
	if d3 < 4*time.Second || d3 > 4*time.Second+250*time.Millisecond {
		t.Fatalf("attempt3 expected 4s..4s250ms, got %v", d3)
	}
}

func TestRateLimitFor(t *testing.T) {
	cfg := config.Config{
		SMSRatePerSec:   111,
		EmailRatePerSec: 222,
		PushRatePerSec:  333,
	}

	if got := rateLimitFor(cfg, "SMS"); got != 111 {
		t.Fatalf("SMS expected 111, got %d", got)
	}
	if got := rateLimitFor(cfg, "EMAIL"); got != 222 {
		t.Fatalf("EMAIL expected 222, got %d", got)
	}
	if got := rateLimitFor(cfg, "PUSH"); got != 333 {
		t.Fatalf("PUSH expected 333, got %d", got)
	}
	if got := rateLimitFor(cfg, "UNKNOWN"); got != 0 {
		t.Fatalf("UNKNOWN expected 0, got %d", got)
	}
}
