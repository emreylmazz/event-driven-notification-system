package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/Kite1717/event-driven-notification-system/internal/observability"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

type WebhookClient struct {
	baseURL string
	httpc   *http.Client
	logger  *observability.Logger
}

// NewWebhookClient keeps backward-compat (default logger).
func NewWebhookClient(baseURL string) *WebhookClient {
	return NewWebhookClientWithLogger(baseURL, observability.NewLogger("local"))
}

// NewWebhookClientWithLogger allows structured logging and correlation-friendly logs.
func NewWebhookClientWithLogger(baseURL string, logger *observability.Logger) *WebhookClient {
	baseURL = strings.TrimSpace(baseURL)

	lg := logger
	if lg == nil {
		lg = observability.NewLogger("local")
	}

	return &WebhookClient{
		baseURL: baseURL,
		httpc: &http.Client{
			Timeout:   5 * time.Second,
			Transport: otelhttp.NewTransport(http.DefaultTransport),
		},
		logger: lg.With("component", "webhook_client"),
	}
}

type SendRequest struct {
	To      string `json:"to"`
	Channel string `json:"channel"`
	Content string `json:"content"`
}

type SendResponse struct {
	MessageID string `json:"messageId"`
	Status    string `json:"status"`
	Timestamp string `json:"timestamp"`
}

func (c *WebhookClient) Send(ctx context.Context, req SendRequest) (int, []byte, *SendResponse, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return 0, nil, nil, err
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL, bytes.NewReader(body))
	if err != nil {
		return 0, nil, nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")

	start := time.Now()
	resp, err := c.httpc.Do(httpReq)
	if err != nil {
		return 0, nil, nil, err
	}

	// Use request-scoped logger if present (correlation id etc.)
	lg := observability.LoggerFromContext(ctx, c.logger)

	defer func() {
		if err := resp.Body.Close(); err != nil {
			lg.Error("webhook response body close failed", "err", err)
		}
	}()

	raw, readErr := io.ReadAll(resp.Body)
	if readErr != nil {
		// Still return status to help caller decide retry/mark failed
		lg.Error("webhook response read failed", "err", readErr, "status", resp.StatusCode)
		return resp.StatusCode, nil, nil, readErr
	}

	lg.Info("webhook response",
		"status", resp.StatusCode,
		"durationMs", time.Since(start).Milliseconds(),
	)

	// success expected: 202 with json {messageId,status,timestamp}
	if resp.StatusCode == http.StatusAccepted {
		var parsed SendResponse
		if err := json.Unmarshal(raw, &parsed); err != nil {
			// provider accepted but response unexpected => still treat as success
			return resp.StatusCode, raw, nil, nil
		}
		return resp.StatusCode, raw, &parsed, nil
	}

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		// any 2xx treated as success
		return resp.StatusCode, raw, nil, nil
	}

	return resp.StatusCode, raw, nil, fmt.Errorf("provider returned status %d", resp.StatusCode)
}
