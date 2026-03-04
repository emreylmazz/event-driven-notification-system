package realtime

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func newWSServer(t *testing.T, h *Hub) (*httptest.Server, string) {
	t.Helper()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.ServeWS(w, r)
	}))

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	return srv, wsURL
}

func dialWS(t *testing.T, url string) *websocket.Conn {
	t.Helper()
	d := websocket.Dialer{}
	c, _, err := d.Dial(url, nil)
	if err != nil {
		t.Fatalf("dial ws failed: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func readWithTimeout(t *testing.T, c *websocket.Conn, d time.Duration) ([]byte, bool) {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(d))
	_, msg, err := c.ReadMessage()
	if err != nil {
		return nil, false
	}
	return msg, true
}

func sendJSON(t *testing.T, c *websocket.Conn, v any) {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}
	if err := c.WriteMessage(websocket.TextMessage, b); err != nil {
		t.Fatalf("write message failed: %v", err)
	}
}

type gotAck struct {
	Type           string `json:"type"`
	Action         string `json:"action"`
	NotificationID string `json:"notificationId"`
}

func waitAck(t *testing.T, c *websocket.Conn, wantAction, wantID string) {
	t.Helper()

	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) {
		b, ok := readWithTimeout(t, c, 150*time.Millisecond)
		if !ok {
			continue
		}
		var a gotAck
		if err := json.Unmarshal(b, &a); err != nil {
			continue
		}
		if a.Type == "subscription.ack" && a.Action == wantAction && a.NotificationID == wantID {
			return
		}
	}
	t.Fatalf("did not receive ack action=%s id=%s", wantAction, wantID)
}

func assertNoReceive(t *testing.T, c *websocket.Conn, d time.Duration) {
	t.Helper()
	if _, ok := readWithTimeout(t, c, d); ok {
		t.Fatalf("expected no message, but received one")
	}
}

func TestServeWS_Unsubscribe_StopsReceiving(t *testing.T) {
	h := NewHub(nil)
	srv, base := newWSServer(t, h)
	defer srv.Close()

	c := dialWS(t, base+"/ws/notifications")

	// subscribe and wait ack
	sendJSON(t, c, map[string]string{
		"action":         "subscribe",
		"notificationId": "n1",
	})
	waitAck(t, c, "subscribed", "n1")

	// sanity: receives while subscribed
	payload1 := []byte(`{"notificationId":"n1","status":"SCHEDULED"}`)
	h.broadcast("n1", payload1)
	if _, ok := readWithTimeout(t, c, 800*time.Millisecond); !ok {
		t.Fatalf("expected message while subscribed")
	}

	// unsubscribe and wait ack
	sendJSON(t, c, map[string]string{
		"action":         "unsubscribe",
		"notificationId": "n1",
	})
	waitAck(t, c, "unsubscribed", "n1")

	// broadcast again => should NOT receive
	payload2 := []byte(`{"notificationId":"n1","status":"SENT"}`)
	h.broadcast("n1", payload2)
	assertNoReceive(t, c, 250*time.Millisecond)
}

func TestServeWS_QueryParamInitialSubscription(t *testing.T) {
	h := NewHub(nil)
	srv, base := newWSServer(t, h)
	defer srv.Close()

	// connect with ?notificationId=n9 and WAIT ack (server sends it on connect)
	c := dialWS(t, base+"/ws/notifications?notificationId=n9")
	waitAck(t, c, "subscribed", "n9")

	payload := []byte(`{"notificationId":"n9","status":"PROCESSING"}`)
	h.broadcast("n9", payload)

	got, ok := readWithTimeout(t, c, 800*time.Millisecond)
	if !ok {
		t.Fatalf("expected a message for n9, got none")
	}
	if string(got) != string(payload) {
		t.Fatalf("unexpected payload.\nwant: %s\ngot:  %s", payload, got)
	}
}

func TestServeWS_NotSubscribed_DoesNotReceive(t *testing.T) {
	h := NewHub(nil)
	srv, base := newWSServer(t, h)
	defer srv.Close()

	c := dialWS(t, base+"/ws/notifications")

	h.broadcast("x1", []byte(`{"notificationId":"x1","status":"SENT"}`))
	assertNoReceive(t, c, 250*time.Millisecond)
}

func TestPublishUpdate_NilRedis_DoesNotPanic(t *testing.T) {
	PublishUpdate(context.Background(), nil, UpdateMessage{
		NotificationID: "n1",
		Status:         "SENT",
		UpdatedAt:      time.Now().UTC(),
	})
}

func TestHub_Broadcast_SendsOnlyToSubscribedClient(t *testing.T) {
	h := NewHub(nil)

	// subscribed client
	c1 := &Client{
		send: make(chan []byte, 1),
		subs: map[string]struct{}{},
	}
	c1.addSub("n1")

	// not subscribed client
	c2 := &Client{
		send: make(chan []byte, 1),
		subs: map[string]struct{}{},
	}

	h.addClient(c1)
	h.addClient(c2)

	payload := []byte(`{"notificationId":"n1","status":"PROCESSING"}`)
	h.broadcast("n1", payload)

	// c1 should receive
	select {
	case got := <-c1.send:
		if string(got) != string(payload) {
			t.Fatalf("unexpected payload.\nwant: %s\ngot:  %s", payload, got)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatalf("expected subscribed client to receive message")
	}

	// c2 should NOT receive
	select {
	case got := <-c2.send:
		t.Fatalf("expected unsubscribed client to receive nothing, got: %s", got)
	case <-time.After(100 * time.Millisecond):
		// ok
	}
}
