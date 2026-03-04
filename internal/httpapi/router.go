package httpapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Kite1717/event-driven-notification-system/internal/config"
	"github.com/Kite1717/event-driven-notification-system/internal/observability"
	"github.com/Kite1717/event-driven-notification-system/internal/queue"
	"github.com/Kite1717/event-driven-notification-system/internal/realtime"
	"github.com/Kite1717/event-driven-notification-system/internal/store"
)

type healthResponse struct {
	Status string `json:"status"`
	DB     string `json:"db"`
	Redis  string `json:"redis"`
	Time   string `json:"time"`
}

type RouterDeps struct {
	PG           *store.Postgres
	Redis        *queue.Redis
	Repo         *store.NotificationRepo
	Enqueuer     *queue.Enqueuer
	TemplateRepo *store.TemplateRepo
	Hub          *realtime.Hub
}

func NewRouter(cfg config.Config, logger *observability.Logger, deps RouterDeps) http.Handler {
	mux := http.NewServeMux()

	// OpenAPI
	mux.HandleFunc("/openapi.yaml", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		serveOpenAPIYAML(w, r)
	})

	mux.HandleFunc("/docs", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		serveDocs(w, r)
	})

	// WebSocket updates (status push)
	mux.HandleFunc("/ws/notifications", func(w http.ResponseWriter, r *http.Request) {
		if deps.Hub == nil {
			w.WriteHeader(http.StatusNotImplemented)
			return
		}
		deps.Hub.ServeWS(w, r)
	})

	// healthz
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if deps.PG == nil || deps.Redis == nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("ok"))
			return
		}
		lg := observability.LoggerFromContext(r.Context(), logger)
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
				lg.Error("healthz db ping failed", "err", dbErr)
			}
			if rdErr != nil {
				resp.Redis = "error"
				lg.Error("healthz redis ping failed", "err", rdErr)
			}
		}

		writeJSON(w, code, resp)
	})

	// GET /v1/notifications (list)  OR  POST /v1/notifications (create)
	mux.HandleFunc("/v1/notifications", func(w http.ResponseWriter, r *http.Request) {
		lg := observability.LoggerFromContext(r.Context(), logger)
		switch r.Method {

		case http.MethodGet:
			// list with filters + pagination
			q := r.URL.Query()

			status := strings.ToUpper(strings.TrimSpace(q.Get("status")))
			channel := strings.ToUpper(strings.TrimSpace(q.Get("channel")))

			page := atoiDefault(q.Get("page"), 1)
			limit := atoiDefault(q.Get("limit"), 20)
			if limit > 200 {
				limit = 200
			}

			var fromPtr *time.Time
			var toPtr *time.Time

			if v := strings.TrimSpace(q.Get("from")); v != "" {
				t, err := parseTimeAny(v)
				if err != nil {
					writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_from"})
					return
				}
				fromPtr = &t
			}
			if v := strings.TrimSpace(q.Get("to")); v != "" {
				t, err := parseTimeAny(v)
				if err != nil {
					writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_to"})
					return
				}
				toPtr = &t
			}

			var statusPtr *string
			var channelPtr *string
			if status != "" {
				statusPtr = &status
			}
			if channel != "" {
				channelPtr = &channel
			}

			items, total, err := deps.Repo.ListNotifications(r.Context(), store.ListNotificationsFilter{
				Status:  statusPtr,
				Channel: channelPtr,
				From:    fromPtr,
				To:      toPtr,
				Page:    page,
				Limit:   limit,
			})
			if err != nil {
				lg.Error("list notifications failed", "err", err)
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "db_error"})
				return
			}

			type ItemDTO struct {
				ID            string     `json:"id"`
				Recipient     string     `json:"recipient"`
				Channel       string     `json:"channel"`
				Priority      string     `json:"priority"`
				Status        string     `json:"status"`
				AttemptCount  int        `json:"attemptCount"`
				MaxAttempts   int        `json:"maxAttempts"`
				NextRetryAt   *time.Time `json:"nextRetryAt,omitempty"`
				CorrelationID string     `json:"correlationId"`
				CreatedAt     time.Time  `json:"createdAt"`
				UpdatedAt     time.Time  `json:"updatedAt"`
			}

			out := make([]ItemDTO, 0, len(items))
			for _, n := range items {
				out = append(out, ItemDTO{
					ID:            n.ID,
					Recipient:     n.Recipient,
					Channel:       n.Channel,
					Priority:      n.Priority,
					Status:        n.Status,
					AttemptCount:  n.AttemptCount,
					MaxAttempts:   n.MaxAttempts,
					NextRetryAt:   n.NextRetryAt,
					CorrelationID: n.CorrelationID,
					CreatedAt:     n.CreatedAt,
					UpdatedAt:     n.UpdatedAt,
				})
			}

			writeJSON(w, http.StatusOK, map[string]any{
				"page":  page,
				"limit": limit,
				"total": total,
				"items": out,
			})
			return

		case http.MethodPost:
			// create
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

			finalContent, code, msg := applyTemplate(
				r.Context(),
				deps.TemplateRepo,
				req.Content,
				req.Template,
				req.TemplateID,
				req.Vars,
			)
			if code != 0 {
				writeJSON(w, code, map[string]string{"error": msg})
				return
			}
			req.Content = finalContent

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
			if tp := observability.TraceParentFromContext(r.Context()); tp != "" {
				n.TraceParent = &tp
			}

			var scheduledPtr *time.Time
			if strings.TrimSpace(req.ScheduledAt) != "" {
				t, err := parseTimeAny(strings.TrimSpace(req.ScheduledAt))
				if err != nil {
					writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_scheduled_at"})
					return
				}
				tt := t.UTC()
				scheduledPtr = &tt
			}

			// Idempotency
			idemKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))

			created := true
			if idemKey != "" {
				var err error
				created, err = deps.Repo.CreateWithIdempotency(r.Context(), idemKey, n)
				if err != nil {
					lg.Error("create with idempotency db failed", "err", err)
					writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "db_error"})
					return
				}
			} else {
				if err := deps.Repo.Create(r.Context(), n); err != nil {
					lg.Error("create notification db failed", "err", err)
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

			if scheduledPtr != nil {
				// mark scheduled, do not enqueue
				if err := deps.Repo.MarkScheduled(r.Context(), n.ID, *scheduledPtr); err != nil {
					lg.Error("mark scheduled failed", "err", err, "id", n.ID)
					writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "db_error"})
					return
				}

				resp := CreateNotificationResponse{
					ID:            n.ID,
					Status:        "SCHEDULED",
					CorrelationID: n.CorrelationID,
				}
				writeJSON(w, http.StatusCreated, resp)
				return
			}

			// enqueue
			if err := deps.Enqueuer.Enqueue(r.Context(), n.Channel, n.Priority, n.ID); err != nil {
				lg.Error("enqueue failed", "err", err, "id", n.ID)
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "enqueue_error"})
				return
			}

			// mark queued
			if err := deps.Repo.SetStatusQueued(r.Context(), n.ID); err != nil {
				lg.Error("set queued failed", "err", err, "id", n.ID)
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "db_error"})
				return
			}

			realtime.PublishUpdate(r.Context(), deps.Redis, realtime.UpdateMessage{
				NotificationID: n.ID,
				Status:         "QUEUED",
				UpdatedAt:      time.Now().UTC(),
				CorrelationID:  n.CorrelationID,
				Channel:        n.Channel,
				Priority:       n.Priority,
			})

			resp := CreateNotificationResponse{
				ID:            n.ID,
				Status:        "QUEUED",
				CorrelationID: n.CorrelationID,
			}
			writeJSON(w, http.StatusCreated, resp)
			return

		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
	})

	// GET /v1/notifications/{id}
	// POST /v1/notifications/{id}/cancel
	mux.HandleFunc("/v1/notifications/", func(w http.ResponseWriter, r *http.Request) {
		lg := observability.LoggerFromContext(r.Context(), logger)
		path := strings.TrimPrefix(r.URL.Path, "/v1/notifications/")
		path = strings.Trim(path, "/")
		if path == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "missing_id"})
			return
		}

		parts := strings.Split(path, "/")

		// /v1/notifications/{id}
		if len(parts) == 1 {
			if r.Method != http.MethodGet {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}

			id := strings.TrimSpace(parts[0])
			if id == "" {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "missing_id"})
				return
			}

			n, err := deps.Repo.GetByID(r.Context(), id)
			if err != nil {
				lg.Error("get notification failed", "err", err, "id", id)
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "db_error"})
				return
			}
			if n == nil {
				writeJSON(w, http.StatusNotFound, map[string]string{"error": "not_found"})
				return
			}

			attempts, err := deps.Repo.ListAttempts(r.Context(), id)
			if err != nil {
				lg.Error("list attempts failed", "err", err, "id", id)
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "db_error"})
				return
			}

			type AttemptDTO struct {
				AttemptNo      int       `json:"attemptNo"`
				ResponseStatus *int      `json:"responseStatus,omitempty"`
				Error          *string   `json:"error,omitempty"`
				LatencyMs      *int      `json:"latencyMs,omitempty"`
				CreatedAt      time.Time `json:"createdAt"`
			}

			resp := map[string]any{
				"id":            n.ID,
				"recipient":     n.Recipient,
				"channel":       n.Channel,
				"priority":      n.Priority,
				"status":        n.Status,
				"content":       n.Content,
				"attemptCount":  n.AttemptCount,
				"maxAttempts":   n.MaxAttempts,
				"nextRetryAt":   n.NextRetryAt,
				"correlationId": n.CorrelationID,
				"createdAt":     n.CreatedAt,
				"updatedAt":     n.UpdatedAt,
			}

			var attemptDTOs []AttemptDTO
			for _, a := range attempts {
				attemptDTOs = append(attemptDTOs, AttemptDTO{
					AttemptNo:      a.AttemptNo,
					ResponseStatus: a.ResponseStatus,
					Error:          a.Error,
					LatencyMs:      a.LatencyMs,
					CreatedAt:      a.CreatedAt,
				})
			}
			resp["attempts"] = attemptDTOs

			writeJSON(w, http.StatusOK, resp)
			return
		}

		// /v1/notifications/{id}/cancel
		if len(parts) == 2 && strings.EqualFold(parts[1], "cancel") {
			if r.Method != http.MethodPost {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}

			id := strings.TrimSpace(parts[0])
			if id == "" {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "missing_id"})
				return
			}

			canceled, exists, currentStatus, err := deps.Repo.CancelIfPendingOrQueued(r.Context(), id)
			if err != nil {
				lg.Error("cancel notification failed", "err", err, "id", id)
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "db_error"})
				return
			}

			if !exists {
				writeJSON(w, http.StatusNotFound, map[string]string{"error": "not_found"})
				return
			}

			if !canceled {
				writeJSON(w, http.StatusConflict, map[string]any{
					"error":  "not_cancelable",
					"status": currentStatus,
				})
				return
			}

			realtime.PublishUpdate(r.Context(), deps.Redis, realtime.UpdateMessage{
				NotificationID: id,
				Status:         "CANCELED",
				UpdatedAt:      time.Now().UTC(),
			})

			writeJSON(w, http.StatusOK, map[string]any{
				"id":     id,
				"status": "CANCELED",
			})
			return
		}

		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not_found"})
	})

	// POST /v1/notifications/batch
	mux.HandleFunc("/v1/notifications/batch", func(w http.ResponseWriter, r *http.Request) {
		lg := observability.LoggerFromContext(r.Context(), logger)
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}

		var req CreateBatchRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_json"})
			return
		}

		if len(req.Notifications) == 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "empty_batch"})
			return
		}
		if len(req.Notifications) > 1000 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "batch_too_large"})
			return
		}

		// Normalize + validate each item
		items := make([]*store.Notification, 0, len(req.Notifications))
		var batchTraceParent *string
		if tp := observability.TraceParentFromContext(r.Context()); tp != "" {
			batchTraceParent = &tp
		}
		for i := range req.Notifications {
			nreq := req.Notifications[i]
			nreq.Channel = strings.ToUpper(strings.TrimSpace(nreq.Channel))
			nreq.Priority = strings.ToUpper(strings.TrimSpace(nreq.Priority))
			if nreq.Priority == "" {
				nreq.Priority = "NORMAL"
			}

			if err := validateCreate(nreq); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]any{
					"error": "invalid_item",
					"index": i,
					"cause": err.Error(),
				})
				return
			}

			items = append(items, &store.Notification{
				Recipient:   nreq.Recipient,
				Channel:     nreq.Channel,
				Content:     nreq.Content,
				Priority:    nreq.Priority,
				Status:      "PENDING",
				TraceParent: batchTraceParent,
			})
		}

		// Batch create (+ optional idempotency)
		idemKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))

		var batchID string
		var created bool
		var err error

		if idemKey != "" {
			batchID, created, err = deps.Repo.CreateBatchWithIdempotency(r.Context(), idemKey, len(items))
			if err != nil {
				lg.Error("create batch with idempotency failed", "err", err)
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "db_error"})
				return
			}

			// Already exists => return existing batch content, do NOT re-insert, do NOT re-enqueue
			if !created {
				ids, err := deps.Repo.ListNotificationIDsByBatch(r.Context(), batchID)
				if err != nil {
					lg.Error("list batch ids failed", "err", err, "batchId", batchID)
					writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "db_error"})
					return
				}

				writeJSON(w, http.StatusOK, CreateBatchResponse{
					BatchID:         batchID,
					RequestedCount:  len(ids),
					NotificationIDs: ids,
				})
				return
			}
		} else {
			batchID, err = deps.Repo.CreateBatch(r.Context(), len(items))
			if err != nil {
				lg.Error("create batch failed", "err", err)
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "db_error"})
				return
			}
		}

		// Insert notifications (transaction)
		if err := deps.Repo.CreateNotificationsForBatch(r.Context(), batchID, items); err != nil {
			lg.Error("create notifications for batch failed", "err", err, "batchId", batchID)
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "db_error"})
			return
		}

		// Enqueue each + mark queued (best-effort)
		ids := make([]string, 0, len(items))
		for _, n := range items {
			ids = append(ids, n.ID)

			if err := deps.Enqueuer.Enqueue(r.Context(), n.Channel, n.Priority, n.ID); err != nil {
				lg.Error("enqueue failed (batch item)", "err", err, "id", n.ID, "batchId", batchID)
				// enqueue fail => mark failed to avoid stuck PENDING items
				_ = deps.Repo.MarkFailed(r.Context(), n.ID)
				continue
			}
			if err := deps.Repo.SetStatusQueued(r.Context(), n.ID); err != nil {
				lg.Error("set queued failed (batch item)", "err", err, "id", n.ID, "batchId", batchID)
				// queued update fail => mark failed
				_ = deps.Repo.MarkFailed(r.Context(), n.ID)
				continue
			}
		}

		writeJSON(w, http.StatusCreated, CreateBatchResponse{
			BatchID:         batchID,
			RequestedCount:  len(items),
			NotificationIDs: ids,
		})
	})

	// GET /v1/batches/{batchId}
	mux.HandleFunc("/v1/batches/", func(w http.ResponseWriter, r *http.Request) {
		lg := observability.LoggerFromContext(r.Context(), logger)
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}

		batchID := strings.TrimPrefix(r.URL.Path, "/v1/batches/")
		batchID = strings.Trim(batchID, "/")
		batchID = strings.TrimSpace(batchID)
		if batchID == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "missing_batch_id"})
			return
		}

		summary, err := deps.Repo.GetBatchSummary(r.Context(), batchID)
		if err != nil {
			lg.Error("get batch summary failed", "err", err, "batchId", batchID)
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "db_error"})
			return
		}
		if summary == nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "not_found"})
			return
		}

		q := r.URL.Query()
		includeItems := strings.EqualFold(strings.TrimSpace(q.Get("includeItems")), "true")

		resp := map[string]any{
			"batchId":        summary.BatchID,
			"requestedCount": summary.RequestedCount,
			"createdAt":      summary.CreatedAt,
			"total":          summary.Total,
			"breakdown": map[string]int{
				"PENDING":    summary.Pending,
				"QUEUED":     summary.Queued,
				"PROCESSING": summary.Processing,
				"SENT":       summary.Sent,
				"FAILED":     summary.Failed,
				"CANCELED":   summary.Canceled,
				"SCHEDULED":  summary.Scheduled,
			},
		}

		if !includeItems {
			writeJSON(w, http.StatusOK, resp)
			return
		}

		page := atoiDefault(q.Get("page"), 1)
		limit := atoiDefault(q.Get("limit"), 20)
		if limit > 200 {
			limit = 200
		}

		items, total, err := deps.Repo.ListNotificationsByBatch(r.Context(), store.ListByBatchFilter{
			BatchID: batchID,
			Page:    page,
			Limit:   limit,
		})
		if err != nil {
			lg.Error("list batch notifications failed", "err", err, "batchId", batchID)
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "db_error"})
			return
		}

		type ItemDTO struct {
			ID            string     `json:"id"`
			Recipient     string     `json:"recipient"`
			Channel       string     `json:"channel"`
			Priority      string     `json:"priority"`
			Status        string     `json:"status"`
			AttemptCount  int        `json:"attemptCount"`
			MaxAttempts   int        `json:"maxAttempts"`
			NextRetryAt   *time.Time `json:"nextRetryAt,omitempty"`
			CorrelationID string     `json:"correlationId"`
			CreatedAt     time.Time  `json:"createdAt"`
			UpdatedAt     time.Time  `json:"updatedAt"`
		}

		out := make([]ItemDTO, 0, len(items))
		for _, n := range items {
			out = append(out, ItemDTO{
				ID:            n.ID,
				Recipient:     n.Recipient,
				Channel:       n.Channel,
				Priority:      n.Priority,
				Status:        n.Status,
				AttemptCount:  n.AttemptCount,
				MaxAttempts:   n.MaxAttempts,
				NextRetryAt:   n.NextRetryAt,
				CorrelationID: n.CorrelationID,
				CreatedAt:     n.CreatedAt,
				UpdatedAt:     n.UpdatedAt,
			})
		}

		resp["itemsPage"] = map[string]any{
			"page":  page,
			"limit": limit,
			"total": total,
			"items": out,
		}

		writeJSON(w, http.StatusOK, resp)
	})

	// GET /metrics (JSON)
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		if deps.PG == nil || deps.Redis == nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("# metrics unavailable (no deps)\n"))
			return
		}
		lg := observability.LoggerFromContext(r.Context(), logger)
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}

		q := r.URL.Query()
		windowSeconds := atoiDefault(q.Get("windowSeconds"), 300)
		if windowSeconds < 30 {
			windowSeconds = 30
		}
		if windowSeconds > 3600 {
			windowSeconds = 3600
		}
		since := time.Now().UTC().Add(-time.Duration(windowSeconds) * time.Second)

		// DB metrics
		sent, failed, err := deps.Repo.CountResultsSince(r.Context(), since)
		if err != nil {
			lg.Error("metrics count results failed", "err", err)
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "db_error"})
			return
		}

		avgLatency, err := deps.Repo.AvgLatencySince(r.Context(), since)
		if err != nil {
			lg.Error("metrics avg latency failed", "err", err)
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "db_error"})
			return
		}

		// Queue depth (keys: 3 channels x 3 priorities)
		channels := []string{"EMAIL", "SMS", "PUSH"}
		priorities := []string{"HIGH", "NORMAL", "LOW"}

		queueDepth := map[string]any{}
		totalDepth := int64(0)

		for _, ch := range channels {
			for _, pr := range priorities {
				key := fmt.Sprintf("q:%s:%s", strings.ToLower(ch), strings.ToLower(pr))

				n, err := deps.Redis.LLen(r.Context(), key)
				if err != nil {
					lg.Error("metrics llen failed", "err", err, "key", key)
					continue
				}
				queueDepth[fmt.Sprintf("%s_%s", ch, pr)] = n
				totalDepth += n
			}
		}

		writeJSON(w, http.StatusOK, map[string]any{
			"windowSeconds": windowSeconds,
			"since":         since.Format(time.RFC3339),
			"results": map[string]any{
				"sent":   sent,
				"failed": failed,
			},
			"attempts": map[string]any{
				"avgLatencyMs": avgLatency,
			},
			"queues": map[string]any{
				"totalDepth": totalDepth,
				"depth":      queueDepth,
			},
		})
	})

	mux.HandleFunc("/v1/templates", func(w http.ResponseWriter, r *http.Request) {
		lg := observability.LoggerFromContext(r.Context(), logger)
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if deps.TemplateRepo == nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "template_repo_unavailable"})
			return
		}

		var req CreateTemplateRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_json"})
			return
		}
		req.Name = strings.TrimSpace(req.Name)
		req.Body = strings.TrimSpace(req.Body)

		if req.Name == "" || req.Body == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "name_and_body_required"})
			return
		}

		tpl, err := deps.TemplateRepo.Create(r.Context(), req.Name, req.Body)
		if err != nil {
			lg.Error("create template failed", "err", err)
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "db_error"})
			return
		}

		writeJSON(w, http.StatusCreated, map[string]any{
			"id":        tpl.ID,
			"name":      tpl.Name,
			"body":      tpl.Body,
			"createdAt": tpl.CreatedAt,
		})
	})

	mux.HandleFunc("/v1/templates/", func(w http.ResponseWriter, r *http.Request) {
		lg := observability.LoggerFromContext(r.Context(), logger)
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if deps.TemplateRepo == nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "template_repo_unavailable"})
			return
		}

		id := strings.TrimPrefix(r.URL.Path, "/v1/templates/")
		id = strings.Trim(id, "/")
		id = strings.TrimSpace(id)
		if id == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "missing_id"})
			return
		}

		tpl, err := deps.TemplateRepo.GetByID(r.Context(), id)
		if err != nil {
			lg.Error("get template failed", "err", err, "id", id)
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "db_error"})
			return
		}
		if tpl == nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "not_found"})
			return
		}

		writeJSON(w, http.StatusOK, map[string]any{
			"id":        tpl.ID,
			"name":      tpl.Name,
			"body":      tpl.Body,
			"createdAt": tpl.CreatedAt,
			"updatedAt": tpl.UpdatedAt,
		})
	})

	return observability.CorrelationMiddleware(logger)(
		observability.RequestLogMiddleware(logger)(mux),
	)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func atoiDefault(s string, def int) int {
	s = strings.TrimSpace(s)
	if s == "" {
		return def
	}
	n, err := strconv.Atoi(s)
	if err != nil {
		return def
	}
	return n
}

func parseTimeAny(s string) (time.Time, error) {
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t, nil
	}
	if t, err := time.Parse("2006-01-02", s); err == nil {
		return t.UTC(), nil
	}
	return time.Time{}, fmt.Errorf("invalid time: %s", s)
}
