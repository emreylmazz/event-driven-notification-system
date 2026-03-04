APP ?= notify-system

GO ?= go
GOLANGCI_LINT ?= golangci-lint
COMPOSE ?= docker compose

.PHONY: test race lint fmt tidy \
	run-api run-worker run-scheduler \
	deps-up deps-down deps-logs deps-ps \
	migrate migrate-up migrate-down

test:
	$(GO) test ./...

race:
	$(GO) test -race ./...

fmt:
	$(GO) fmt ./...

lint:
	$(GOLANGCI_LINT) run --timeout=5m

tidy:
	$(GO) mod tidy

run-api:
	$(GO) run ./cmd/api

run-worker:
	$(GO) run ./cmd/worker

run-scheduler:
	$(GO) run ./cmd/scheduler

deps-up:
	$(COMPOSE) -p $(APP) up -d

deps-down:
	$(COMPOSE) -p $(APP) down

deps-logs:
	$(COMPOSE) -p $(APP) logs -f

deps-ps:
	$(COMPOSE) -p $(APP) ps

migrate:
	$(GO) run ./cmd/migrate -direction=$(DIRECTION)

migrate-up:
	$(MAKE) migrate DIRECTION=up

migrate-down:
	$(MAKE) migrate DIRECTION=down
