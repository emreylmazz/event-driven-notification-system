package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Kite1717/event-driven-notification-system/internal/config"
	"github.com/Kite1717/event-driven-notification-system/internal/httpapi"
	"github.com/Kite1717/event-driven-notification-system/internal/observability"
	"github.com/Kite1717/event-driven-notification-system/internal/queue"
	"github.com/Kite1717/event-driven-notification-system/internal/realtime"
	"github.com/Kite1717/event-driven-notification-system/internal/store"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

func main() {
	cfg := config.MustLoad()
	logger := observability.NewLogger(cfg.AppEnv)

	ctx := context.Background()

	traceShutdown, err := observability.InitTracing(ctx, cfg, logger)
	if err != nil {
		logger.Error("tracing init failed", "err", err)
		os.Exit(1)
	}
	defer func() { _ = traceShutdown(context.Background()) }()

	pg, err := store.NewPostgres(ctx, cfg.Database)
	if err != nil {
		logger.Error("postgres init failed", "err", err)
		os.Exit(1)
	}
	defer pg.Close()

	rds, err := queue.NewRedis(cfg.RedisURL)
	if err != nil {
		logger.Error("redis init failed", "err", err)
		os.Exit(1)
	}
	defer func() { _ = rds.Close() }()

	// realtime hub (Redis PubSub -> WS)
	hub := realtime.NewHub(rds)
	hub.Start()
	defer hub.Close()

	// deps
	repo := store.NewNotificationRepo(pg)
	enq := queue.NewEnqueuer(rds)
	tplRepo := store.NewTemplateRepo(pg)

	deps := httpapi.RouterDeps{
		PG:           pg,
		Redis:        rds,
		Repo:         repo,
		Enqueuer:     enq,
		TemplateRepo: tplRepo,
		Hub:          hub,
	}

	logger.Info("api starting", "addr", cfg.APIAddr, "env", cfg.AppEnv)

	srv := &http.Server{
		Addr:              cfg.APIAddr,
		Handler:           otelhttp.NewHandler(httpapi.NewRouter(cfg, logger, deps), "http"),
		ReadHeaderTimeout: 5 * time.Second,
	}

	// Graceful shutdown
	stopCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("http server error", "err", err)
			os.Exit(1)
		}
	}()

	<-stopCtx.Done()
	logger.Info("shutdown signal received")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_ = srv.Shutdown(shutdownCtx)
	logger.Info("api stopped")
}
