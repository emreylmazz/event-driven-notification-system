package observability

import (
	"context"
)

type ctxKey string

const (
	ctxKeyCorrelationID ctxKey = "correlation_id"
	ctxKeyLogger        ctxKey = "logger"
)

func WithCorrelationID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, ctxKeyCorrelationID, id)
}

func CorrelationIDFromContext(ctx context.Context) string {
	v := ctx.Value(ctxKeyCorrelationID)
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

func WithLogger(ctx context.Context, l *Logger) context.Context {
	return context.WithValue(ctx, ctxKeyLogger, l)
}

// LoggerFromContext returns a request-scoped logger if present, otherwise fallback.
func LoggerFromContext(ctx context.Context, fallback *Logger) *Logger {
	v := ctx.Value(ctxKeyLogger)
	if l, ok := v.(*Logger); ok && l != nil {
		return l
	}
	return fallback
}
