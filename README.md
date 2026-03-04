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