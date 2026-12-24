# Simple Makefile for Tomato Live

.PHONY: all build run test itest verify clean watch docker-run docker-down migrate-up migrate-down migrate-verify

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

verify:
	@echo "Running go vet and race-enabled tests..."
	@go vet ./...
	@go test -race ./...
	@echo ""
	@echo "Load & invariant check instructions:"
	@echo "  1. Start server:  go run ./cmd/api"
	@echo "  2. Run k6 load test (native):"
	@echo "       BASE_URL=http://localhost:8081 WEBHOOK_SECRET=whsec_aiopen_r2_test k6 run tests/load/dispatch.js"
	@echo "     Or via Docker:"
	@echo "       docker run --rm -i --network host -v \"$(CURDIR)/tests/load:/load\" grafana/k6 run -e BASE_URL=http://127.0.0.1:8081 -e WEBHOOK_SECRET=whsec_aiopen_r2_test /load/dispatch.js"
	@echo "  3. Verify SQL invariants:"
	@echo "       docker exec -i tomato_postgres psql -U tomato -d tomato_live -v ON_ERROR_STOP=1 < tests/load/verify_invariants.sql"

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
