APP?=notify-system

.PHONY: test run-api run-worker run-scheduler tidy deps-up deps-down deps-logs migrate-up migrate-down

test:
	go test ./...

tidy:
	go mod tidy

run-api:
	go run ./cmd/api

run-worker:
	go run ./cmd/worker

run-scheduler:
	go run ./cmd/scheduler

deps-up:
	docker-compose up -d

deps-down:
	docker-compose down

deps-logs:
	docker-compose logs -f

migrate-up:
	go run ./cmd/migrate -direction=up

migrate-down:
	go run ./cmd/migrate -direction=down