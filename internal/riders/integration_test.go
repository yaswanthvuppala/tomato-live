//go:build integration

package riders_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/joho/godotenv"
	"github.com/redis/go-redis/v9"

	"tomato-live/internal/auth"
	"tomato-live/internal/config"
	"tomato-live/internal/database"
	"tomato-live/internal/riders"
	"tomato-live/internal/server"
)

func TestMarkStaleOfflineRespectsRedisHeartbeatIntegration(t *testing.T) {
	if err := godotenv.Load("../../.env"); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("load root .env: %v", err)
	}
	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	cfg.EnableEvalHooks = true

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	db, err := database.New(ctx, cfg)
	if err != nil {
		t.Fatalf("database.New: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	app, err := server.NewApp(cfg, db)
	if err != nil {
		t.Fatalf("server.NewApp: %v", err)
	}
	ts := httptest.NewServer(app.HTTPServer.Handler)
	t.Cleanup(ts.Close)

	reqBody, _ := json.Marshal(map[string]any{
		"riders": 3, "restaurants": 0, "customers": 0,
		"near":           map[string]float64{"lat": 17.5000, "lng": 77.5000},
		"rider_capacity": 2,
	})
	resp, err := http.Post(ts.URL+"/api/eval/actors", "application/json", bytes.NewReader(reqBody))
	if err != nil {
		t.Fatalf("POST /api/eval/actors: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /api/eval/actors status = %d, want 201", resp.StatusCode)
	}
	var actors auth.EvalActorsResponse
	if err := json.NewDecoder(resp.Body).Decode(&actors); err != nil {
		t.Fatalf("decode actors: %v", err)
	}
	riderLive, riderStale, riderBusy := actors.Riders[0], actors.Riders[1], actors.Riders[2]

	t.Cleanup(func() {
		bg := context.Background()
		for _, r := range actors.Riders {
			var uid string
			_ = db.Pool().QueryRow(bg, `SELECT user_id FROM riders WHERE id = $1`, r.ID).Scan(&uid)
			_ = db.Redis().ZRem(bg, riders.GeoKey, r.ID).Err()
			_ = db.Redis().Del(bg, riders.AliveKey(r.ID), riders.PosKey(r.ID), riders.ActiveOrdersKey(r.ID), riders.OwnerKey(r.ID)).Err()
			_, _ = db.Pool().Exec(bg, `DELETE FROM riders WHERE id = $1`, r.ID)
			if uid != "" {
				_, _ = db.Pool().Exec(bg, `DELETE FROM users WHERE id = $1`, uid)
			}
		}
	})

	// All 3 riders look stale in Postgres (last_seen_at = NOW() - 90s).
	if _, err := db.Pool().Exec(ctx, `
		UPDATE riders
		SET last_seen_at = NOW() - INTERVAL '90 seconds', status = 'AVAILABLE', active_orders = 0
		WHERE id = ANY($1::uuid[])`,
		[]string{riderLive.ID, riderStale.ID, riderBusy.ID}); err != nil {
		t.Fatalf("seed stale timestamps: %v", err)
	}
	// riderBusy carries 1 active order -> must NOT be flipped OFFLINE.
	if _, err := db.Pool().Exec(ctx, `UPDATE riders SET active_orders = 1 WHERE id = $1`, riderBusy.ID); err != nil {
		t.Fatalf("seed active order on riderBusy: %v", err)
	}
	// riderStale and riderBusy lose their Redis alive keys; riderLive KEEPS its live Redis heartbeat.
	if err := db.Redis().Del(ctx, riders.AliveKey(riderStale.ID), riders.AliveKey(riderBusy.ID)).Err(); err != nil {
		t.Fatalf("delete alive keys: %v", err)
	}

	flipped, err := app.RidersService.MarkStaleOfflineOnce(ctx, 60*time.Second)
	if err != nil {
		t.Fatalf("MarkStaleOfflineOnce: %v", err)
	}
	if flipped < 1 {
		t.Fatalf("expected at least 1 rider flipped offline, got %d", flipped)
	}

	var stLive, stStale, stBusy string
	_ = db.Pool().QueryRow(ctx, `SELECT status FROM riders WHERE id = $1`, riderLive.ID).Scan(&stLive)
	_ = db.Pool().QueryRow(ctx, `SELECT status FROM riders WHERE id = $1`, riderStale.ID).Scan(&stStale)
	_ = db.Pool().QueryRow(ctx, `SELECT status FROM riders WHERE id = $1`, riderBusy.ID).Scan(&stBusy)

	if stLive != riders.StatusAvailable {
		t.Fatalf("riderLive status = %q, want AVAILABLE (Redis heartbeat was live)", stLive)
	}
	if stStale != riders.StatusOffline {
		t.Fatalf("riderStale status = %q, want OFFLINE", stStale)
	}
	if stBusy != riders.StatusAvailable {
		t.Fatalf("riderBusy status = %q, want AVAILABLE (carrying active order)", stBusy)
	}
	if _, err := db.Redis().ZScore(ctx, riders.GeoKey, riderStale.ID).Result(); !errors.Is(err, redis.Nil) {
		t.Fatalf("expected riderStale removed from %s, got err=%v", riders.GeoKey, err)
	}
}
