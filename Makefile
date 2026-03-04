APP?=notify-system

.PHONY: test run-api run-worker run-scheduler tidy deps-up deps-down deps-logs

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