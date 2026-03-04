package realtime

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/Kite1717/event-driven-notification-system/internal/queue"
	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"
)

const (
	RedisChannelNotificationUpdates = "notification_updates"
)

type UpdateMessage struct {
	Type           string     `json:"type"`
	NotificationID string     `json:"notificationId"`
	Status         string     `json:"status"`
	AttemptCount   int        `json:"attemptCount,omitempty"`
	NextRetryAt    *time.Time `json:"nextRetryAt,omitempty"`
	UpdatedAt      time.Time  `json:"updatedAt"`
	CorrelationID  string     `json:"correlationId,omitempty"`
	Channel        string     `json:"channel,omitempty"`
	Priority       string     `json:"priority,omitempty"`
}

type clientMsg struct {
	Action         string `json:"action"`
	NotificationID string `json:"notificationId"`
}
type ackMsg struct {
	Type           string `json:"type"`
	Action         string `json:"action"`
	NotificationID string `json:"notificationId,omitempty"`
}

type Client struct {
	conn *websocket.Conn
	send chan []byte

	mu   sync.RWMutex
	subs map[string]struct{} // notification IDs
}

func (h *Hub) sendAck(c *Client, action, notificationID string) {
	ack := ackMsg{
		Type:           "subscription.ack",
		Action:         action,
		NotificationID: notificationID,
	}
	b, err := json.Marshal(ack)
	if err != nil {
		return
	}
	select {
	case c.send <- b:
	default:
	}
}

func (c *Client) subscribed(id string) bool {
	c.mu.RLock()
	_, ok := c.subs[id]
	c.mu.RUnlock()
	return ok
}

func (c *Client) addSub(id string) {
	c.mu.Lock()
	c.subs[id] = struct{}{}
	c.mu.Unlock()
}

func (c *Client) delSub(id string) {
	c.mu.Lock()
	delete(c.subs, id)
	c.mu.Unlock()
}

type Hub struct {
	rds *queue.Redis

	mu      sync.RWMutex
	clients map[*Client]struct{}

	ctx    context.Context
	cancel context.CancelFunc
}

func NewHub(rds *queue.Redis) *Hub {
	ctx, cancel := context.WithCancel(context.Background())
	return &Hub{
		rds:     rds,
		clients: map[*Client]struct{}{},
		ctx:     ctx,
		cancel:  cancel,
	}
}

func (h *Hub) Close() { h.cancel() }

func (h *Hub) Start() {
	go h.redisLoop()
}

func (h *Hub) redisLoop() {
	if h.rds == nil || h.rds.Client == nil {
		return
	}
	sub := h.rds.Client.Subscribe(h.ctx, RedisChannelNotificationUpdates)
	defer func() { _ = sub.Close() }()

	ch := sub.Channel(redis.WithChannelSize(256))
	for {
		select {
		case <-h.ctx.Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			payload := []byte(msg.Payload)
			// Parse once to allow filtering by notificationId
			var u UpdateMessage
			if err := json.Unmarshal(payload, &u); err != nil {
				continue
			}
			h.broadcast(u.NotificationID, payload)
		}
	}
}

func (h *Hub) broadcast(notificationID string, payload []byte) {
	h.mu.RLock()
	defer h.mu.RUnlock()

	for c := range h.clients {
		if notificationID == "" || !c.subscribed(notificationID) {
			continue
		}
		select {
		case c.send <- payload:
		default:
			// slow client; drop
		}
	}
}

func (h *Hub) addClient(c *Client) {
	h.mu.Lock()
	h.clients[c] = struct{}{}
	h.mu.Unlock()
}

func (h *Hub) removeClient(c *Client) {
	h.mu.Lock()
	delete(h.clients, c)
	h.mu.Unlock()
}

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin: func(r *http.Request) bool {
		// Assessment: allow all origins (behind reverse proxy you'd restrict this)
		return true
	},
}

// ServeWS upgrades the request to WebSocket.
//
// Client protocol:
//   - Connect to: GET /ws/notifications
//   - Send: {"action":"subscribe","notificationId":"<id>"} (repeatable)
//   - Send: {"action":"unsubscribe","notificationId":"<id>"}
func (h *Hub) ServeWS(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		http.Error(w, "ws upgrade failed: "+err.Error(), http.StatusInternalServerError)
		return
	}

	c := &Client{
		conn: conn,
		send: make(chan []byte, 64),
		subs: map[string]struct{}{},
	}

	h.addClient(c)

	// optional first subscription via query param (?notificationId=...)
	qid := r.URL.Query().Get("notificationId")
	if qid != "" {
		c.addSub(qid)
		h.sendAck(c, "subscribed", qid)
	}

	go h.writePump(c)
	h.readPump(c)
}

func (h *Hub) readPump(c *Client) {
	defer func() {
		h.removeClient(c)
		_ = c.conn.Close()
	}()
	_ = c.conn.SetReadDeadline(time.Now().Add(60 * time.Second))
	c.conn.SetPongHandler(func(string) error {
		_ = c.conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		return nil
	})

	for {
		_, data, err := c.conn.ReadMessage()
		if err != nil {
			return
		}
		var m clientMsg
		if err := json.Unmarshal(data, &m); err != nil {
			continue
		}
		switch m.Action {
		case "subscribe":
			if m.NotificationID != "" {
				c.addSub(m.NotificationID)
				h.sendAck(c, "subscribed", m.NotificationID)
			}
		case "unsubscribe":
			if m.NotificationID != "" {
				c.delSub(m.NotificationID)
				h.sendAck(c, "unsubscribed", m.NotificationID)
			}
		}

	}
}

func (h *Hub) writePump(c *Client) {
	ticker := time.NewTicker(25 * time.Second)
	defer func() {
		ticker.Stop()
		_ = c.conn.Close()
	}()

	for {
		select {
		case <-h.ctx.Done():
			return
		case msg, ok := <-c.send:
			_ = c.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if !ok {
				_ = c.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}
			if err := c.conn.WriteMessage(websocket.TextMessage, msg); err != nil {
				return
			}
		case <-ticker.C:
			_ = c.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

// PublishUpdate pushes an update to Redis so API WebSocket clients can receive it.
func PublishUpdate(ctx context.Context, rds *queue.Redis, u UpdateMessage) {
	if rds == nil || rds.Client == nil {
		return
	}
	u.Type = "notification.updated"
	b, err := json.Marshal(u)
	if err != nil {
		return
	}
	_ = rds.Client.Publish(ctx, RedisChannelNotificationUpdates, b).Err()
}
