# Event-Driven Notification System (Go)

An event-driven system for asynchronous notification delivery, built with **Go**, composed of **API + Worker + Scheduler** components and featuring a **Redis-backed queue**, **Postgres persistence/auditing**, **idempotency**, **batch ingestion**, **template rendering**, **scheduling (future delivery)**, **retry/backoff**, **rate limiting**, **real-time status push via WebSocket**, and **OpenTelemetry/Jaeger tracing**.

> Module: `github.com/Kite1717/event-driven-notification-system`

---

## Table of Contents

- [Overview](#overview)
- [Features](#features)
- [Architecture](#architecture)
- [Repository Structure](#repository-structure)
- [Quick Start](#quick-start)
  - [Local (with Make)](#local-with-make)
  - [Full Stack via Docker Compose](#full-stack-via-docker-compose)
- [Configuration](#configuration)
- [API Documentation](#api-documentation)
  - [Health](#health)
  - [Notifications](#notifications)
  - [Batch](#batch)
  - [Templates](#templates)
  - [Metrics](#metrics)
  - [WebSocket (Real-time Updates)](#websocket-real-time-updates)
- [Notification Lifecycle & Statuses](#notification-lifecycle--statuses)
- [Queue Design (Redis)](#queue-design-redis)
- [Worker Processing](#worker-processing)
  - [Rate limiting](#rate-limiting)
  - [Retry / Backoff / Jitter](#retry--backoff--jitter)
  - [Claiming (DB-based “lock-like” behavior)](#claiming-db-based-lock-like-behavior)
- [Scheduler Processing](#scheduler-processing)
- [Database Schema](#database-schema)
- [Idempotency](#idempotency)
- [Observability](#observability)
  - [Correlation ID](#correlation-id)
  - [Tracing (OpenTelemetry + Jaeger)](#tracing-opentelemetry--jaeger)
- [Migrations](#migrations)
- [Development Commands](#development-commands)
- [Testing](#testing)
- [Troubleshooting](#troubleshooting)
- [Security / Production Notes](#security--production-notes)

---

## Overview

The system consists of three main processes:

1. **API (`cmd/api`)**
   - Exposes HTTP endpoints.
   - Creates, lists, reads, and cancels notifications.
   - Supports batch creation and template create/get.
   - Broadcasts real-time status updates via WebSocket (Redis PubSub → WS).
   - Serves OpenAPI spec and Redoc docs.

2. **Worker (`cmd/worker`)**
   - Dequeues jobs from Redis (per-channel queues).
   - Atomically “claims” a notification in Postgres by moving it to **PROCESSING**.
   - Sends to a provider (example in this project: webhook).
   - Writes an attempt audit record.
   - Updates status on success/failure and schedules retries.
   - Applies per-channel rate limiting.

3. **Scheduler (`cmd/scheduler`)**
   - Periodically:
     - re-enqueues due retries,
     - enqueues due scheduled notifications,
     - recovers/fails notifications stuck in PROCESSING.

---

## Features

- **Async notification creation** (`POST /v1/notifications`)
- **Priority**: `HIGH | NORMAL | LOW`
- **Channel**: `SMS | EMAIL | PUSH`
- **Status**: `PENDING | QUEUED | PROCESSING | SENT | FAILED | CANCELED | SCHEDULED`
- **Idempotency-Key** support:
  - prevents duplicate notification creation/enqueueing
- **Batch ingestion** (`POST /v1/notifications/batch`, max 1000 items)
- **Scheduling**: `scheduledAt` for future delivery
- **Retry**: exponential backoff + jitter, limited by `maxAttempts`
- **Rate limiting**: per-channel per-second limits (Redis fixed-window)
- **Attempt auditing**: each send attempt stored in `notification_attempts`
- **Metrics**: DB-derived stats + queue depth (JSON)
- **WebSocket**: real-time notification status updates (Redis PubSub → WS)
- **Observability**
  - Correlation ID middleware (`X-Correlation-Id`)
  - OpenTelemetry tracing (Jaeger OTLP exporter)

---

## Architecture

High-level flow:

```
Client
  |
  | POST /v1/notifications (+ optional Idempotency-Key, scheduledAt, template)
  v
API (cmd/api)
  - Postgres: insert notifications row
  - Redis: enqueue into q:{channel}:{priority} (if not scheduled)
  - Postgres: set status QUEUED
  - Redis PubSub: publish "notification.updated"
  |
  v
Redis Queue (Lists)
  |
  v
Worker (cmd/worker)
  - BLPOP: HIGH->NORMAL->LOW
  - Postgres: ClaimForProcessing (update status PROCESSING)
  - Redis rate-limit check
  - Provider webhook send
  - Postgres: attempt insert + mark SENT/FAILED or schedule retry
  - Redis PubSub: publish updates
  |
  v
Scheduler (cmd/scheduler)
  - due retry -> enqueue + mark QUEUED
  - due scheduled -> mark QUEUED + enqueue
  - stuck PROCESSING -> recover/fail
```

---

## Repository Structure

- `cmd/api/`  
  API entrypoint (HTTP router + dependency initialization + graceful shutdown)

- `cmd/worker/`  
  Worker loop: dequeue → claim → rate limit → provider send → attempt + status update

- `cmd/scheduler/`  
  Scheduler loop + tick: due retry / due scheduled / stuck processing recovery

- `cmd/migrate/`  
  `golang-migrate` CLI wrapper

- `internal/config/`  
  Env config loading (`godotenv` + `.env`)

- `internal/httpapi/`  
  HTTP router, validation, template apply, OpenAPI/Redoc serving

- `internal/store/`  
  Postgres connection + NotificationRepo + TemplateRepo

- `internal/queue/`  
  Redis client wrapper, enqueue/dequeue, rate limiter

- `internal/provider/`  
  Example provider: webhook client (otelhttp transport)

- `internal/realtime/`  
  WebSocket hub + Redis PubSub broadcaster

- `internal/observability/`  
  Logger, correlation middleware, request logging middleware, tracing initialization

- `internal/template/`  
  Simple `{{var}}` placeholder renderer

- `migrations/`  
  Postgres migrations

- `docker-compose.yml`, `Dockerfile`  
  Local stack and build setup

---

## Quick Start

### Local (with Make)

**Prerequisites:** Go, Docker (recommended), `make`

1) Create env file:
```bash
cp .env.example .env
```

2) Start dependencies (Postgres + Redis + Jaeger):
```bash
make deps-up
# or
docker-compose up -d
```

3) Run migrations:
```bash
make migrate-up
```

4) Run API:
```bash
make run-api
# http://localhost:8080/healthz
```

5) Run Worker:
```bash
make run-worker
```

6) Run Scheduler:
```bash
make run-scheduler
```

### Full Stack via Docker Compose

```bash
cp .env.docker.example .env.docker
docker-compose up -d --build
docker-compose ps
```

Services:
- API: `http://localhost:8080`
- Jaeger UI: `http://localhost:16686`

---

## Configuration

Use `.env.example` (local) and `.env.docker.example` (compose) as references.

Key environment variables:

- `APP_ENV`: `local|production` (affects logging/tracing behavior)
- `API_ADDR`: default `:8080`
- `DATABASE_URL`: Postgres DSN
- `REDIS_URL`: Redis connection string
- `WEBHOOK_URL`: provider endpoint the Worker calls (**required for worker**)

Rate limits:
- `SMS_RATE_PER_SEC`
- `EMAIL_RATE_PER_SEC`
- `PUSH_RATE_PER_SEC`

Tracing:
- `TRACING_ENABLED=true|false`
- `OTEL_SERVICE_NAME`
- `OTEL_EXPORTER_OTLP_ENDPOINT`  
  - local: `http://localhost:4318`  
  - compose: `http://jaeger:4318`
- `OTEL_TRACES_SAMPLER_ARG` (0.0 - 1.0)

---

## API Documentation

- OpenAPI YAML: `GET /openapi.yaml`
- Redoc UI: `GET /docs`

### Health

`GET /healthz`  
Checks DB + Redis connectivity. Returns `503` if unhealthy.

```bash
curl -s http://localhost:8080/healthz | jq .
```

### Notifications

#### Create (async)

`POST /v1/notifications`

Example body:
```json
{
  "recipient": "user@example.com",
  "channel": "EMAIL",
  "content": "Hello world",
  "priority": "NORMAL",
  "scheduledAt": "2026-02-20T10:00:00Z",
  "template": "Hi {{name}}",
  "templateId": "tpl_123",
  "vars": { "name": "Mustafa" }
}
```

Notes:
- If `priority` is omitted, it defaults to `NORMAL`.
- If `templateId` is provided, the template is loaded from DB and rendered using `vars`, overriding `content`.
- If `scheduledAt` is provided, status becomes `SCHEDULED` and it won’t be enqueued until the Scheduler processes it.

Example request:
```bash
curl -i http://localhost:8080/v1/notifications   -H 'Content-Type: application/json'   -d '{
    "recipient":"test@acme.com",
    "channel":"EMAIL",
    "content":"Hello from API",
    "priority":"HIGH"
  }'
```

Response codes:
- `201 Created` (newly created)
- `200 OK` (idempotency hit)

#### List

`GET /v1/notifications?status=SENT&channel=EMAIL&from=2026-02-01&to=2026-02-20&page=1&limit=20`

```bash
curl -s 'http://localhost:8080/v1/notifications?page=1&limit=5' | jq .
```

#### Get by ID (includes attempts)

`GET /v1/notifications/{id}`

```bash
curl -s http://localhost:8080/v1/notifications/<id> | jq .
```

#### Cancel

`POST /v1/notifications/{id}/cancel`

Cancelable only when status is `PENDING` or `QUEUED`.
- `200 OK` → canceled
- `409 Conflict` → cannot cancel (e.g., `PROCESSING/SENT/FAILED/...`)
- `404 Not Found` → missing id

```bash
curl -i -X POST http://localhost:8080/v1/notifications/<id>/cancel
```

---

### Batch

`POST /v1/notifications/batch` (max 1000 items)

```bash
curl -s http://localhost:8080/v1/notifications/batch   -H 'Content-Type: application/json'   -d '{
    "notifications":[
      {"recipient":"a@acme.com","channel":"EMAIL","content":"A","priority":"HIGH"},
      {"recipient":"b@acme.com","channel":"SMS","content":"B","priority":"LOW"}
    ]
  }' | jq .
```

Batch summary:
- `GET /v1/batches/{batchId}`

Batch with items:
- `GET /v1/batches/{batchId}?includeItems=true&page=1&limit=20`

---

### Templates

Create:
`POST /v1/templates`

```bash
curl -s http://localhost:8080/v1/templates   -H 'Content-Type: application/json'   -d '{"name":"welcome","body":"Hello {{name}}"}' | jq .
```

Get:
`GET /v1/templates/{id}`

---

### Metrics

`GET /metrics?windowSeconds=300`

Includes:
- `results.sent`, `results.failed`: statuses updated within the requested window
- `attempts.avgLatencyMs`: average attempt latency
- `queues.totalDepth` + `queues.depth`: Redis list lengths (3 channels × 3 priorities)

```bash
curl -s 'http://localhost:8080/metrics?windowSeconds=300' | jq .
```

---

### WebSocket (Real-time Updates)

Endpoint:
`ws://localhost:8080/ws/notifications`

Subscribe:
- via query: `ws://.../ws/notifications?notificationId=<id>`
- or via message:
  - `{"action":"subscribe","notificationId":"<id>"}`
  - `{"action":"unsubscribe","notificationId":"<id>"}`

Server push example:
```json
{
  "type":"notification.updated",
  "notificationId":"...",
  "status":"QUEUED",
  "attemptCount":0,
  "updatedAt":"2026-02-17T12:00:00Z"
}
```

---

## Notification Lifecycle & Statuses

- `PENDING`
  - Initial state for newly created notifications.
  - Also used when a retry is scheduled (`next_retry_at` is set).
- `QUEUED`
  - Successfully pushed to Redis and persisted in DB.
- `PROCESSING`
  - Claimed by a Worker.
- `SENT`
  - Successfully delivered by the provider (e.g., webhook returned 2xx).
- `FAILED`
  - Exceeded max attempts or encountered a non-retryable error.
- `CANCELED`
  - Only possible while `PENDING`/`QUEUED`.
- `SCHEDULED`
  - Created for future delivery (`scheduledAt`); Scheduler will enqueue when due.

---

## Queue Design (Redis)

Redis list key format:

```
q:{channel}:{priority}
```

Examples:
- `q:email:high`
- `q:sms:normal`
- `q:push:low`

Dequeue order:
- Worker performs a blocking pop (`BLPOP`) over **HIGH → NORMAL → LOW** per channel.

---

## Worker Processing

### Rate limiting

Implemented as a fixed window per second:
- Key: `rl:{channel}:{unix_second}`
- `INCR` + `EXPIRE 2s`

Limits are configured via env:
- `SMS_RATE_PER_SEC`
- `EMAIL_RATE_PER_SEC`
- `PUSH_RATE_PER_SEC`

When rate-limited:
- Worker does **not** increment attempt count (since it didn’t actually send).
- Sets `PENDING` + `next_retry_at = now + 1s`.
- Publishes an update so clients can see it in real-time.

### Retry / Backoff / Jitter

Retryable conditions typically include:
- network/dial errors
- HTTP `429`
- HTTP `>= 500`

Backoff:
- `1s, 2s, 4s, ...` capped at `5m`
- jitter: `0–250ms`

Attempt semantics:
- Attempt count increases only when an actual provider send is attempted.
- Rate limiting and similar short-circuit cases do not count as attempts.

### Claiming (DB-based “lock-like” behavior)

After dequeuing an ID from Redis:
- Worker uses `ClaimForProcessing` to atomically transition from `QUEUED|PENDING` → `PROCESSING`.
- This ensures only one worker processes the same notification even if duplicates appear in the queue.

---

## Scheduler Processing

Scheduler ticks every second and performs:

1) **Due retries**
- Finds `status='PENDING' AND next_retry_at <= now()`
- Enqueues to Redis
- Marks as `QUEUED`

2) **Due scheduled**
- Finds `status='SCHEDULED' AND scheduled_at <= now()`
- Claims using `FOR UPDATE SKIP LOCKED`
- Marks as `QUEUED` and enqueues
- If enqueue fails, marks as `FAILED`

3) **Stuck PROCESSING recovery**
- Finds `status='PROCESSING'` older than a threshold (`stuckAfter = 30s`)
- If `attemptCount >= maxAttempts` → `FAILED`
- Else → `PENDING` + `next_retry_at=NOW()` (recover and retry)

---

## Database Schema

See the `migrations/` directory for the canonical definitions.

### `notifications`

Core fields:
- `id` (UUID PK)
- `recipient`, `channel`, `content`, `priority`
- `status`
- `scheduled_at`
- `attempt_count`, `max_attempts`, `next_retry_at`
- `provider_message_id`
- `correlation_id` (UUID)
- `idempotency_key` (unique)
- `trace_parent` (trace propagation)
- `created_at`, `updated_at` (often via trigger on update)

### `notification_attempts`

Audit for every attempt:
- `notification_id`, `attempt_no`
- `request_payload` (jsonb)
- `response_status`, `response_body`
- `error`, `latency_ms`
- `created_at`

### `notification_batches`

Batch header:
- `id`
- `idempotency_key` (unique)
- `requested_count`
- `created_at`

### `templates`

- `id` (TEXT PK)
- `name`, `body`
- `created_at`, `updated_at`

---

## Idempotency

Supported operations:
- `POST /v1/notifications` via `Idempotency-Key`
- `POST /v1/notifications/batch` via `Idempotency-Key`

Behavior:
- Reusing the same key returns the existing record(s) and does **not** enqueue duplicates.
- Create response:
  - first call → `201`
  - subsequent calls → `200`

---

## Observability

### Correlation ID

Header: `X-Correlation-Id`
- If missing, the server generates one.
- Echoed back in the response.
- Included in logs for easy request tracing.

### Tracing (OpenTelemetry + Jaeger)

API:
- Uses `otelhttp.NewHandler` to trace HTTP requests.

Worker/Scheduler:
- Initializes tracing via `InitTracing`.
- Can attach processing spans to the original trace using stored `trace_parent` (if present).

Jaeger:
- UI: `http://localhost:16686`
- OTLP HTTP endpoint: `http://localhost:4318` (compose service: `http://jaeger:4318`)

---

## Migrations

Using Make targets:
```bash
make migrate-up
make migrate-down
```

Using CLI:
```bash
go run ./cmd/migrate -direction=up
go run ./cmd/migrate -direction=down
```

---

## Development Commands

Common Make targets:

- `make test`          → run all tests
- `make race`          → run tests with race detector
- `make fmt`           → gofmt
- `make lint`          → golangci-lint
- `make tidy`          → go mod tidy
- `make deps-up`       → docker compose up -d
- `make deps-down`     → docker compose down
- `make deps-logs`     → docker compose logs -f
- `make deps-ps`       → docker compose ps
- `make run-api`       → run API
- `make run-worker`    → run Worker
- `make run-scheduler` → run Scheduler

---

## Testing

Run:
```bash
make test
# or
go test ./...
```

Typical coverage areas:
- template rendering
- HTTP validation/router
- rate limiter
- provider client
- scheduler tick logic
- config loading

---

## Troubleshooting

- **Worker fails with “WEBHOOK_URL is required”**
  - Set `WEBHOOK_URL` in `.env`.

- **`/healthz` returns 503**
  - Ensure Postgres/Redis are running:
    ```bash
    docker-compose ps
    docker-compose logs -f postgres redis
    ```

- **Migrations fail**
  - Verify `DATABASE_URL`.
  - Ensure Postgres is ready (wait for compose health checks).

- **WebSocket connects but no updates**
  - Ensure API, Worker, and Scheduler point to the same Redis instance.
  - Check worker/scheduler logs for publish events.
  - Confirm you subscribed to the correct notification ID.

- **Queue depth increases but nothing gets processed**
  - Ensure Worker is running.
  - Rate limits might be too low.
  - Provider endpoint may be failing/unreachable.

---

## Security / Production Notes

This repository is an **assessment / reference implementation** and includes intentional simplifications:

- WebSocket `CheckOrigin` may be permissive (restrict in production).
- Provider is a webhook example (replace with real email/SMS/push integrations).
- Metrics are JSON, not Prometheus format.
- Rate limiter uses a fixed window; token/leaky bucket may be preferable in prod.
- Redis lists are used for queues; streams or dedicated queue systems can provide stronger ack/retry semantics.
- Some error handling is “best-effort” for simplicity.

---

## License

Not specified.
