package observability

import (
	"crypto/rand"
	"encoding/hex"
	"net/http"
	"strings"
	"time"
)


type statusWriter struct {
	http.ResponseWriter
	status int
	bytes  int
}

const CorrelationHeader = "X-Correlation-Id"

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
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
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
			sw := &statusWriter{ResponseWriter: w}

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
