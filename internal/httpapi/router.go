package httpapi

import (
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/Kite1717/event-driven-notification-system/internal/config"
	"github.com/Kite1717/event-driven-notification-system/internal/observability"
	"github.com/Kite1717/event-driven-notification-system/internal/queue"
	"github.com/Kite1717/event-driven-notification-system/internal/store"
)

type healthResponse struct {
	Status string `json:"status"`
	DB     string `json:"db"`
	Redis  string `json:"redis"`
	Time   string `json:"time"`
}

type RouterDeps struct {
	PG       *store.Postgres
	Redis    *queue.Redis
	Repo     *store.NotificationRepo
	Enqueuer *queue.Enqueuer
}

func NewRouter(cfg config.Config, logger *observability.Logger, deps RouterDeps) http.Handler {
	mux := http.NewServeMux()

	// healthz
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		dbErr := deps.PG.Ping(r.Context())
		rdErr := deps.Redis.Ping(r.Context())

		resp := healthResponse{
			Status: "ok",
			DB:     "ok",
			Redis:  "ok",
			Time:   time.Now().UTC().Format(time.RFC3339),
		}

		code := http.StatusOK
		if dbErr != nil || rdErr != nil {
			resp.Status = "degraded"
			code = http.StatusServiceUnavailable
			if dbErr != nil {
				resp.DB = "error"
				logger.Error("healthz db ping failed", "err", dbErr)
			}
			if rdErr != nil {
				resp.Redis = "error"
				logger.Error("healthz redis ping failed", "err", rdErr)
			}
		}

		writeJSON(w, code, resp)
	})

	// POST /v1/notifications
	mux.HandleFunc("/v1/notifications", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}

		var req CreateNotificationRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_json"})
			return
		}

		// normalize defaults
		req.Channel = strings.ToUpper(strings.TrimSpace(req.Channel))
		req.Priority = strings.ToUpper(strings.TrimSpace(req.Priority))
		if req.Priority == "" {
			req.Priority = "NORMAL"
		}

		if err := validateCreate(req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}

		n := &store.Notification{
			Recipient: req.Recipient,
			Channel:   req.Channel,
			Content:   req.Content,
			Priority:  req.Priority,
			Status:    "PENDING",
		}

		//Idempotency
		idemKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))

		created := true
		if idemKey != "" {
			var err error
			created, err = deps.Repo.CreateWithIdempotency(r.Context(), idemKey, n)
			if err != nil {
				logger.Error("create with idempotency db failed", "err", err)
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "db_error"})
				return
			}
		} else {
			if err := deps.Repo.Create(r.Context(), n); err != nil {
				logger.Error("create notification db failed", "err", err)
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "db_error"})
				return
			}
		}

		// Already exists => do NOT enqueue again
		if !created {
			resp := CreateNotificationResponse{
				ID:            n.ID,
				Status:        n.Status,
				CorrelationID: n.CorrelationID,
			}
			writeJSON(w, http.StatusOK, resp)
			return
		}

		// enqueue
		if err := deps.Enqueuer.Enqueue(r.Context(), n.Channel, n.Priority, n.ID); err != nil {
			logger.Error("enqueue failed", "err", err, "id", n.ID)
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "enqueue_error"})
			return
		}

		// mark queued
		if err := deps.Repo.SetStatusQueued(r.Context(), n.ID); err != nil {
			logger.Error("set queued failed", "err", err, "id", n.ID)
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "db_error"})
			return
		}

		resp := CreateNotificationResponse{
			ID:            n.ID,
			Status:        "QUEUED",
			CorrelationID: n.CorrelationID,
		}
		writeJSON(w, http.StatusCreated, resp)
	})

	return mux
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
