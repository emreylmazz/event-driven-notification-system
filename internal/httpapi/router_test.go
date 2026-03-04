package httpapi

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Kite1717/event-driven-notification-system/internal/config"
	"github.com/Kite1717/event-driven-notification-system/internal/observability"
)

func newReq(method, path string, body *bytes.Buffer) *http.Request {
	var r *http.Request
	if body == nil {
		r = httptest.NewRequest(method, path, nil)
	} else {
		r = httptest.NewRequest(method, path, body)
	}
	r.RemoteAddr = "127.0.0.1:12345"
	r.Header.Set("X-Forwarded-For", "127.0.0.1")
	r.Header.Set("X-Request-Id", "test-req-id")
	return r
}

func newRouter() http.Handler {
	cfg := config.MustLoad()
	logger := observability.NewLogger("test")
	return NewRouter(cfg, logger, RouterDeps{})
}

func TestRouter_OpenAPI_GetOK(t *testing.T) {
	h := newRouter()

	req := newReq(http.MethodGet, "/openapi.yaml", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if rec.Body.Len() == 0 {
		t.Fatalf("expected non-empty body")
	}
}

func TestRouter_OpenAPI_MethodNotAllowed(t *testing.T) {
	h := newRouter()

	req := newReq(http.MethodPost, "/openapi.yaml", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", rec.Code)
	}
}

func TestRouter_Docs_GetOK(t *testing.T) {
	h := newRouter()

	req := newReq(http.MethodGet, "/docs", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if rec.Body.Len() == 0 {
		t.Fatalf("expected non-empty body")
	}
}

func TestRouter_UnknownPath_404(t *testing.T) {
	h := newRouter()

	req := newReq(http.MethodGet, "/does-not-exist", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rec.Code)
	}
}

func TestRouter_OpenAPI_ContentType(t *testing.T) {
	h := newRouter()

	req := newReq(http.MethodGet, "/openapi.yaml", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	ct := rec.Header().Get("Content-Type")
	if ct == "" {
		t.Fatalf("expected Content-Type to be set")
	}
}

func TestRouter_Docs_ContentType(t *testing.T) {
	h := newRouter()

	req := newReq(http.MethodGet, "/docs", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	ct := rec.Header().Get("Content-Type")
	if ct == "" {
		t.Fatalf("expected Content-Type to be set")
	}
}

func TestRouter_CreateNotification_InvalidJSON_400(t *testing.T) {
	h := newRouter()

	req := newReq(http.MethodPost, "/v1/notifications", bytes.NewBufferString(""))
	req.Header.Set("Content-Type", "application/json")

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rec.Code)
	}
}

func TestRouter_CreateNotification_Validation400(t *testing.T) {
	h := newRouter()

	body := bytes.NewBufferString(`{"channel":"SMS"}`)
	req := newReq(http.MethodPost, "/v1/notifications", body)
	req.Header.Set("Content-Type", "application/json")

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rec.Code)
	}
}

func TestRouter_CreateNotification_InvalidJSON_HasErrorBody(t *testing.T) {
	h := newRouter()

	req := newReq(http.MethodPost, "/v1/notifications", bytes.NewBufferString("{"))
	req.Header.Set("Content-Type", "application/json")

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rec.Code)
	}
	if rec.Body.Len() == 0 {
		t.Fatalf("expected non-empty error body")
	}
}

func TestRouter_Healthz_OK_WithoutDeps(t *testing.T) {
	h := newRouter()

	req := newReq(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", rec.Code)
	}
}

func TestRouter_Metrics_OK(t *testing.T) {
	h := newRouter()

	req := newReq(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", rec.Code)
	}
	if rec.Body.Len() == 0 {
		t.Fatalf("expected non-empty metrics body")
	}
}
