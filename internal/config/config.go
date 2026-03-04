package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/joho/godotenv"
)

type Config struct {
	AppEnv     string // local/dev/prod
	APIAddr    string // :8080
	Database   string // postgres DSN
	RedisURL   string // redis url
	WebhookURL string // provider webhook endpoint (used by worker)

	// OpenTelemetry / Distributed Tracing
	TracingEnabled   bool
	OtelServiceName  string
	OtelExporterOTLP string // e.g. http://jaeger:4318
	OtelSampleRatio  float64
	//rate limit configs
	SMSRatePerSec   int
	EmailRatePerSec int
	PushRatePerSec  int
}

func MustLoad() Config {
	_ = godotenv.Load()

	cfg := Config{
		AppEnv:     getenv("APP_ENV", "local"),
		APIAddr:    getenv("API_ADDR", ":8080"),
		Database:   getenv("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/notify?sslmode=disable"),
		RedisURL:   getenv("REDIS_URL", "redis://localhost:6379/0"),
		WebhookURL: getenv("WEBHOOK_URL", "https://webhook.site/"),

		TracingEnabled:   getenvBool("TRACING_ENABLED", true),
		OtelServiceName:  getenv("OTEL_SERVICE_NAME", "notify"),
		OtelExporterOTLP: getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4318"),
		// Using the standard OpenTelemetry env var for sampler arg (0.0 - 1.0)
		OtelSampleRatio: getenvFloat("OTEL_TRACES_SAMPLER_ARG", 0.2),
		SMSRatePerSec:   getenvInt("SMS_RATE_PER_SEC", 100),
		EmailRatePerSec: getenvInt("EMAIL_RATE_PER_SEC", 100),
		PushRatePerSec:  getenvInt("PUSH_RATE_PER_SEC", 100),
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

func getenvInt(k string, def int) int {
	v := os.Getenv(k)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}

func getenvBool(k string, def bool) bool {
	v := os.Getenv(k)
	if v == "" {
		return def
	}
	s := strings.TrimSpace(strings.ToLower(v))
	if s == "1" || s == "true" || s == "yes" || s == "y" {
		return true
	}
	if s == "0" || s == "false" || s == "no" || s == "n" {
		return false
	}
	return def
}

func getenvFloat(k string, def float64) float64 {
	v := os.Getenv(k)
	if v == "" {
		return def
	}
	n, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return def
	}
	return n
}
