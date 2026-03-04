package main

import (
	"github.com/Kite1717/event-driven-notification-system/internal/config"
	"github.com/Kite1717/event-driven-notification-system/internal/observability"
)

func main() {
	cfg := config.MustLoad()
	logger := observability.NewLogger(cfg.AppEnv)
	logger.Info("scheduler starting")
	logger.Info("scheduler stopped (stub)")
}
