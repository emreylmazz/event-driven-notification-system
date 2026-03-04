package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Kite1717/event-driven-notification-system/internal/config"
	"github.com/Kite1717/event-driven-notification-system/internal/httpapi"
	"github.com/Kite1717/event-driven-notification-system/internal/observability"
)

func TestAPI_Router_ServesOpenAPI(t *testing.T) {
	cfg := config.MustLoad()
	logger := observability.NewLogger("test")

	h := httpapi.NewRouter(cfg, logger, httpapi.RouterDeps{})

	req := httptest.NewRequest(http.MethodGet, "/openapi.yaml", nil)
	rec := httptest.NewRecorder()

	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if rec.Body.Len() == 0 {
		t.Fatalf("expected non-empty openapi.yaml")
	}
}

func TestAPI_Router_ServesDocs(t *testing.T) {
	cfg := config.MustLoad()
	logger := observability.NewLogger("test")

	h := httpapi.NewRouter(cfg, logger, httpapi.RouterDeps{})

	req := httptest.NewRequest(http.MethodGet, "/docs", nil)
	rec := httptest.NewRecorder()

	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
}

func TestAPI_CreateNotification_InvalidJSON_Returns400(t *testing.T) {
	cfg := config.MustLoad()
	logger := observability.NewLogger("test")

	h := httpapi.NewRouter(cfg, logger, httpapi.RouterDeps{})

	req := httptest.NewRequest(http.MethodPost, "/v1/notifications", bytes.NewBufferString("{"))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest && rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 400/422, got %d", rec.Code)
	}
}

func TestAPI_CreateNotification_MissingFields_Returns400(t *testing.T) {
	cfg := config.MustLoad()
	logger := observability.NewLogger("test")

	h := httpapi.NewRouter(cfg, logger, httpapi.RouterDeps{})

	req := httptest.NewRequest(http.MethodPost, "/v1/notifications", bytes.NewBufferString(`{}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest && rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 400/422, got %d", rec.Code)
	}
}
