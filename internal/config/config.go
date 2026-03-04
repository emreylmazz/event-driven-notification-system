package config

import (
	"fmt"
	"os"
)

type Config struct {
	AppEnv   string // local/dev/prod
	APIAddr  string // :8080
	Database string // postgres DSN (later)
	RedisURL string // redis url (later)
}

func MustLoad() Config {
	cfg := Config{
		AppEnv:   getenv("APP_ENV", "local"),
		APIAddr: getenv("API_ADDR", ":8080"),
		Database: getenv("DATABASE_URL",
			"postgres://postgres:postgres@localhost:5432/notify?sslmode=disable"),
		RedisURL: getenv("REDIS_URL", "redis://localhost:6379/0"),
	}

	// Minimal sanity checks
	if cfg.APIAddr == "" {
		panic("API_ADDR is required")
	}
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
