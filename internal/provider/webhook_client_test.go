package provider

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestWebhookClient_Send_Success202_ParsesResponse(t *testing.T) {
	var gotMethod string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"messageId":"m1","status":"accepted","timestamp":"2026-02-17T00:00:00Z"}`))
	}))
	defer srv.Close()

	c := NewWebhookClient(srv.URL)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	status, raw, parsed, err := c.Send(ctx, SendRequest{
		To:      "user1",
		Channel: "SMS",
		Content: "hello",
	})
	if err != nil {
		t.Fatalf("expected nil, got %v", err)
	}
	if status != http.StatusAccepted {
		t.Fatalf("expected 202, got %d", status)
	}
	if len(raw) == 0 {
		t.Fatalf("expected raw body")
	}
	if parsed == nil || parsed.MessageID != "m1" {
		t.Fatalf("expected parsed messageId=m1, got %+v", parsed)
	}
	if gotMethod != http.MethodPost {
		t.Fatalf("expected POST, got %s", gotMethod)
	}
}

func TestWebhookClient_Send_Success200_NoParseRequired(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`ok`))
	}))
	defer srv.Close()

	c := NewWebhookClient(srv.URL)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	status, raw, parsed, err := c.Send(ctx, SendRequest{
		To:      "user1",
		Channel: "SMS",
		Content: "hello",
	})
	if err != nil {
		t.Fatalf("expected nil, got %v", err)
	}
	if status != http.StatusOK {
		t.Fatalf("expected 200, got %d", status)
	}
	if string(raw) != "ok" {
		t.Fatalf("expected raw=ok, got %q", string(raw))
	}
	if parsed != nil {
		t.Fatalf("expected parsed=nil, got %+v", parsed)
	}
}

func TestWebhookClient_Send_FailsOn500(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`fail`))
	}))
	defer srv.Close()

	c := NewWebhookClient(srv.URL)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	status, raw, parsed, err := c.Send(ctx, SendRequest{
		To:      "user1",
		Channel: "SMS",
		Content: "hello",
	})
	if err == nil {
		t.Fatalf("expected error")
	}
	if status != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", status)
	}
	if len(raw) == 0 {
		t.Fatalf("expected raw body")
	}
	if parsed != nil {
		t.Fatalf("expected parsed=nil, got %+v", parsed)
	}
}

func TestWebhookClient_Send_Timeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(300 * time.Millisecond)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	c := NewWebhookClient(srv.URL)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	_, _, _, err := c.Send(ctx, SendRequest{
		To:      "user1",
		Channel: "SMS",
		Content: "hello",
	})
	if err == nil {
		t.Fatalf("expected timeout error")
	}
}
