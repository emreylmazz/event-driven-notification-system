# syntax=docker/dockerfile:1

FROM golang:1.24-alpine AS build
WORKDIR /app

RUN apk add --no-cache ca-certificates git

# Go deps
COPY go.mod go.sum ./
RUN go mod download

# Source
COPY . .

# Build binaries
RUN CGO_ENABLED=0 GOOS=linux go build -o /out/api ./cmd/api
RUN CGO_ENABLED=0 GOOS=linux go build -o /out/worker ./cmd/worker
RUN CGO_ENABLED=0 GOOS=linux go build -o /out/scheduler ./cmd/scheduler
RUN CGO_ENABLED=0 GOOS=linux go build -o /out/migrate ./cmd/migrate

FROM alpine:3.20
WORKDIR /app

RUN apk add --no-cache ca-certificates tzdata

# Binaries
COPY --from=build /out/api /app/api
COPY --from=build /out/worker /app/worker
COPY --from=build /out/scheduler /app/scheduler
COPY --from=build /out/migrate /app/migrate

# Migrations must be inside the image for migrate to work
COPY migrations /app/migrations

EXPOSE 8080

# default (compose override)
CMD ["/app/api"]
