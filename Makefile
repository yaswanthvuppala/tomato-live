# Simple Makefile for Tomato Live

.PHONY: all build run test itest clean watch docker-run docker-down migrate-up migrate-down migrate-verify

all: build test

build:
	@echo "Building..."
	@go build -o main.exe ./cmd/api

run:
	@go run ./cmd/api

docker-run:
	@docker compose up -d

docker-down:
	@docker compose down

migrate-up:
	@go run ./cmd/migrate up

migrate-down:
	@go run ./cmd/migrate down

migrate-verify:
	@go run ./cmd/migrate verify

test:
	@echo "Testing..."
	@go test -race ./... -v

itest:
	@echo "Running integration tests..."
	@go test -tags=integration -race ./internal/database -v

clean:
	@echo "Cleaning..."
	@rm -f main main.exe

watch:
	@powershell -ExecutionPolicy Bypass -Command "if (Get-Command air -ErrorAction SilentlyContinue) { \
		air; \
		Write-Output 'Watching...'; \
	} else { \
		Write-Output 'Installing air...'; \
		go install github.com/air-verse/air@latest; \
		air; \
		Write-Output 'Watching...'; \
	}"
