package database

import (
	"context"
	"encoding/json"
	"testing"
)

func TestNilClientIsSafe(t *testing.T) {
	var c *Client

	if c.Pool() != nil {
		t.Fatal("expected nil pool")
	}
	if c.Redis() != nil {
		t.Fatal("expected nil redis client")
	}
	if err := c.Close(); err != nil {
		t.Fatalf("expected nil Close error, got %v", err)
	}

	health := c.Health(context.Background())
	if health.Status != "down" {
		t.Fatalf("status = %q, want down", health.Status)
	}
	if health.Postgres.Status != "down" || health.Postgres.Error == "" {
		t.Errorf("unexpected postgres health: %+v", health.Postgres)
	}
	if health.Redis.Status != "down" || health.Redis.Error == "" {
		t.Errorf("unexpected redis health: %+v", health.Redis)
	}
}

func TestZeroValueClientHealthJSON(t *testing.T) {
	var c Client
	health := c.Health(context.Background())

	raw, err := json.Marshal(health)
	if err != nil {
		t.Fatalf("marshal health: %v", err)
	}

	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal health: %v", err)
	}
	for _, key := range []string{"status", "postgres", "redis"} {
		if _, ok := decoded[key]; !ok {
			t.Errorf("missing key %q in health JSON: %s", key, raw)
		}
	}
}
