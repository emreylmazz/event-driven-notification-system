package config

import (
	"fmt"
	"os"

	"github.com/joho/godotenv"
)

type Config struct {
	AppEnv     string // local/dev/prod
	APIAddr    string // :8080
	Database   string // postgres DSN
	RedisURL   string // redis url
	WebhookURL string // provider webhook endpoint (used by worker)
}

func MustLoad() Config {
	_ = godotenv.Load()

	cfg := Config{
		AppEnv:     getenv("APP_ENV", "local"),
		APIAddr:    getenv("API_ADDR", ":8080"),
		Database:   getenv("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/notify?sslmode=disable"),
		RedisURL:   getenv("REDIS_URL", "redis://localhost:6379/0"),
		WebhookURL: getenv("WEBHOOK_URL", ""),
	}

	// Minimal sanity checks (API requires)
	if cfg.APIAddr == "" {
		panic("API_ADDR is required")
	}

	// NOTE: WEBHOOK_URL is required for the worker, but not for the API.
	return cfg
}

func getenv(k, def string) string {
	v := os.Getenv(k)
	if v == "" {
		return def
	}
	return v
}

func (c Config) String() string {
	return fmt.Sprintf("env=%s addr=%s", c.AppEnv, c.APIAddr)
}
