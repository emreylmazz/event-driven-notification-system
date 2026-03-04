package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

type WebhookClient struct {
	baseURL string
	httpc   *http.Client
}

func NewWebhookClient(baseURL string) *WebhookClient {
	return &WebhookClient{
		baseURL: baseURL,
		httpc: &http.Client{
			Timeout: 5 * time.Second,
		},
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
	body, _ := json.Marshal(req)

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL, bytes.NewReader(body))
	if err != nil {
		return 0, nil, nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := c.httpc.Do(httpReq)
	if err != nil {
		return 0, nil, nil, err
	}
	defer resp.Body.Close()

	raw, _ := io.ReadAll(resp.Body)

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
