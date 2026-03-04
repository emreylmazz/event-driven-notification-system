# Event-Driven Notification System (Go)

## Local run (API)
```bash
make run-api
# http://localhost:8080/healthz
```

## Local dependencies (Postgres + Redis)
```bash
docker-compose up -d
docker-compose ps
```

### Idempotency
`POST /v1/notifications` supports `Idempotency-Key` header.
If the same key is used again, the API returns the existing notification (HTTP 200) and does not enqueue a duplicate.

## WebSocket Updates (Real-time Status Push)

Connect to `ws://<API_ADDR>/ws/notifications`.

- Optional: `?notificationId=<id>` to subscribe immediately.
- Or send messages:
  - `{"action":"subscribe","notificationId":"<id>"}`
  - `{"action":"unsubscribe","notificationId":"<id>"}`

Server pushes events like:
```json
{"type":"notification.updated","notificationId":"...","status":"QUEUED","updatedAt":"2026-02-17T12:00:00Z"}
```
