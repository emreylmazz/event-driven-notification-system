package observability

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"time"

	"github.com/Kite1717/event-driven-notification-system/internal/config"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.28.0"
	oteltrace "go.opentelemetry.io/otel/trace"
)

// InitTracing configures OpenTelemetry tracing and returns a shutdown function.
// It is safe to call even when tracing is disabled.
func InitTracing(ctx context.Context, cfg config.Config, logger *Logger) (func(context.Context) error, error) {
	// Global propagator so we can inject/extract W3C trace context.
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	if !cfg.TracingEnabled {
		return func(context.Context) error { return nil }, nil
	}

	endpoint := cfg.OtelExporterOTLP
	if endpoint == "" {
		endpoint = "http://localhost:4318"
	}
	if _, err := url.Parse(endpoint); err != nil {
		return nil, fmt.Errorf("invalid OTEL_EXPORTER_OTLP_ENDPOINT: %w", err)
	}

	exp, err := otlptracehttp.New(ctx,
		otlptracehttp.WithEndpointURL(endpoint),
		otlptracehttp.WithTimeout(5*time.Second),
	)
	if err != nil {
		return nil, err
	}

	res, err := resource.New(ctx,
		resource.WithFromEnv(),
		resource.WithTelemetrySDK(),
		resource.WithHost(),
		resource.WithAttributes(
			semconv.ServiceName(cfg.OtelServiceName),
			attribute.String("app.env", cfg.AppEnv),
		),
	)
	if err != nil {
		return nil, err
	}

	sampler := sdktrace.ParentBased(sdktrace.TraceIDRatioBased(cfg.OtelSampleRatio))

	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exp),
		sdktrace.WithSampler(sampler),
		sdktrace.WithResource(res),
	)

	otel.SetTracerProvider(tp)

	// Make otelhttp use global propagator and provider.
	otel.SetTracerProvider(tp)

	otel.SetTextMapPropagator(
		propagation.NewCompositeTextMapPropagator(
			propagation.TraceContext{},
			propagation.Baggage{},
		),
	)

	if logger != nil {
		logger.Info("tracing enabled",
			"service", cfg.OtelServiceName,
			"otlp", endpoint,
			"sampleRatio", cfg.OtelSampleRatio,
			"pid", os.Getpid(),
		)
	}

	shutdown := func(ctx context.Context) error {
		err := tp.Shutdown(ctx)
		if errors.Is(err, context.Canceled) {
			return nil
		}
		return err
	}
	return shutdown, nil
}

func Tracer() oteltrace.Tracer {
	return otel.Tracer("notify")
}

// TraceParentFromContext serializes the current span context into W3C "traceparent".
// If no span exists, it returns empty string.
func TraceParentFromContext(ctx context.Context) string {
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	return carrier["traceparent"]
}

// ExtractContextFromTraceParent attaches a parent trace context (if present) to the given ctx.
func ExtractContextFromTraceParent(ctx context.Context, traceparent string) context.Context {
	if traceparent == "" {
		return ctx
	}
	carrier := propagation.MapCarrier{"traceparent": traceparent}
	return otel.GetTextMapPropagator().Extract(ctx, carrier)
}
