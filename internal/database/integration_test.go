//go:build integration

package database

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/joho/godotenv"

	"tomato-live/internal/config"
)

func TestNewAndHealthIntegration(t *testing.T) {
	if err := godotenv.Load("../../.env"); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("load root .env: %v", err)
	}
	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("load config: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	client, err := New(ctx, cfg)
	if err != nil {
		t.Fatalf("database.New failed: %v", err)
	}
	defer func() {
		if err := client.Close(); err != nil {
			t.Errorf("client.Close failed: %v", err)
		}
	}()

	if client.Pool() == nil {
		t.Fatal("expected non-nil pgxpool.Pool")
	}
	if client.Redis() == nil {
		t.Fatal("expected non-nil redis.Client")
	}

	health := client.Health(ctx)
	if health.Status != "up" {
		t.Fatalf("expected status=up, got %+v", health)
	}
	if health.Postgres.Status != "up" || health.Postgres.MaxConns != cfg.DBMaxConns {
		t.Errorf("unexpected postgres health: %+v", health.Postgres)
	}
	if health.Redis.Status != "up" {
		t.Errorf("unexpected redis health: %+v", health.Redis)
	}
}
