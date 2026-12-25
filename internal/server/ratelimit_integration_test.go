//go:build integration

package server

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/joho/godotenv"

	"tomato-live/internal/config"
	"tomato-live/internal/database"
)

func TestRedisRateLimiterConcurrencyIntegration(t *testing.T) {
	if err := godotenv.Load("../../.env"); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("load root .env: %v", err)
	}
	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	db, err := database.New(ctx, cfg)
	if err != nil {
		t.Fatalf("database.New: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	rl := NewRedisRateLimiter(db.Redis())
	key := fmt.Sprintf("it-rl-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		_ = db.Redis().Del(context.Background(), "rl:"+key).Err()
	})

	const total = 25
	const limit = 10
	allowed := make([]bool, total)
	errs := make([]error, total)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < total; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			res, err := rl.Allow(ctx, key, limit, time.Minute)
			errs[idx] = err
			allowed[idx] = res.Allowed
		}(i)
	}
	close(start)
	wg.Wait()

	var okCount, denyCount int
	for i := 0; i < total; i++ {
		if errs[i] != nil {
			t.Fatalf("goroutine %d error: %v", i, errs[i])
		}
		if allowed[i] {
			okCount++
		} else {
			denyCount++
		}
	}
	if okCount != limit || denyCount != total-limit {
		t.Fatalf("got %d allowed and %d denied, want %d and %d", okCount, denyCount, limit, total-limit)
	}

	pttl, err := db.Redis().PTTL(ctx, "rl:"+key).Result()
	if err != nil || pttl <= 0 {
		t.Fatalf("expected positive PTTL on rate-limit key, got pttl=%v err=%v", pttl, err)
	}
}
