package config

import (
	"os"
	"testing"
)

func TestMustLoad_Defaults(t *testing.T) {
	_ = os.Unsetenv("DATABASE_URL")
	_ = os.Unsetenv("REDIS_URL")
	_ = os.Unsetenv("WEBHOOK_URL")
	_ = os.Unsetenv("SMS_RATE_PER_SEC")
	_ = os.Unsetenv("EMAIL_RATE_PER_SEC")
	_ = os.Unsetenv("PUSH_RATE_PER_SEC")

	cfg := MustLoad()

	if cfg.Database == "" {
		t.Fatalf("expected Database default, got empty")
	}
	if cfg.RedisURL == "" {
		t.Fatalf("expected RedisURL default, got empty")
	}
	if cfg.SMSRatePerSec <= 0 || cfg.EmailRatePerSec <= 0 || cfg.PushRatePerSec <= 0 {
		t.Fatalf("expected positive rate defaults, got sms=%d email=%d push=%d",
			cfg.SMSRatePerSec, cfg.EmailRatePerSec, cfg.PushRatePerSec)
	}
}
