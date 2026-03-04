package observability

import (
	"crypto/rand"
	"encoding/hex"
	"net/http"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

type statusWriter struct {
	http.ResponseWriter
	status int
	bytes  int
	wrote  bool
}

const CorrelationHeader = "X-Correlation-Id"

// isWebSocketRequest detects websocket upgrade requests.
// Connection can be "keep-alive, Upgrade" so we use Contains on lowercased value.
func isWebSocketRequest(r *http.Request) bool {
	conn := strings.ToLower(r.Header.Get("Connection"))
	upg := strings.ToLower(r.Header.Get("Upgrade"))
	return strings.Contains(conn, "upgrade") && upg == "websocket"
}

// CorrelationMiddleware ensures every request has a correlation id.
// It stores the id in context and echoes it in response headers.
// It also injects a request-scoped logger into the context.
func CorrelationMiddleware(base *Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			cid := strings.TrimSpace(r.Header.Get(CorrelationHeader))
			if cid == "" {
				cid = newCorrelationID()
			}

			w.Header().Set(CorrelationHeader, cid)

			ctx := WithCorrelationID(r.Context(), cid)
			// If an OpenTelemetry span exists (otelhttp), enrich it with correlationId.
			if span := trace.SpanFromContext(ctx); span != nil {
				span.SetAttributes(attribute.String("correlation_id", cid))
			}
			ctx = WithLogger(ctx, base.With(
				"correlationId", cid,
				"method", r.Method,
				"path", r.URL.Path,
			))

			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

func newCorrelationID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// ---- request logging middleware ----
func (w *statusWriter) WriteHeader(code int) {
	if w.wrote {
		// avoid "superfluous response.WriteHeader" in edge cases
		return
	}
	w.wrote = true
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	if !w.wrote {
		// Ensure we record a status only once and also write header once.
		w.WriteHeader(http.StatusOK)
	}
	n, err := w.ResponseWriter.Write(b)
	w.bytes += n
	return n, err
}

// RequestLogMiddleware logs one line per request with status + latency.
// It expects CorrelationMiddleware to have already injected a request logger into context.
func RequestLogMiddleware(base *Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()

			// otherwise gorilla/websocket's upgrader can trigger superfluous WriteHeader.
			if isWebSocketRequest(r) {
				next.ServeHTTP(w, r)
				return
			}

			sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}

			next.ServeHTTP(sw, r)

			lg := LoggerFromContext(r.Context(), base)
			lg.Info("http request",
				"status", sw.status,
				"bytes", sw.bytes,
				"durationMs", time.Since(start).Milliseconds(),
			)
		})
	}
}
