APP?=notify-system

.PHONY: test run-api run-worker run-scheduler tidy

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
