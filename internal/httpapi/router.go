package httpapi

import (
	"encoding/json"
	"net/http"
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

func NewRouter(cfg config.Config, logger *observability.Logger, pg *store.Postgres, rds *queue.Redis) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		dbErr := pg.Ping(r.Context())
		rdErr := rds.Ping(r.Context())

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

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(resp)
	})

	return mux
}
