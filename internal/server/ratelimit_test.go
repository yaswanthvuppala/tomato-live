package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"tomato-live/internal/auth"
	"tomato-live/internal/config"
	"tomato-live/internal/httputil"
	"tomato-live/internal/payments"
)

type failingLimiter struct{}

func (failingLimiter) Allow(ctx context.Context, key string, limit int, window time.Duration) (RateLimitResult, error) {
	return RateLimitResult{}, errors.New("redis unavailable")
}

func TestMemoryRateLimiterWindowAndReset(t *testing.T) {
	ml := NewMemoryRateLimiter()
	now := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	ml.now = func() time.Time { return now }

	r1, err := ml.Allow(context.Background(), "auth:1.2.3.4", 2, time.Minute)
	if err != nil || !r1.Allowed || r1.Remaining != 1 {
		t.Fatalf("r1 = %+v, err=%v; want allowed remaining=1", r1, err)
	}
	r2, err := ml.Allow(context.Background(), "auth:1.2.3.4", 2, time.Minute)
	if err != nil || !r2.Allowed || r2.Remaining != 0 {
		t.Fatalf("r2 = %+v, err=%v; want allowed remaining=0", r2, err)
	}
	r3, err := ml.Allow(context.Background(), "auth:1.2.3.4", 2, time.Minute)
	if err != nil || r3.Allowed || r3.Remaining != 0 {
		t.Fatalf("r3 = %+v, err=%v; want denied remaining=0", r3, err)
	}

	// Advance past window expiry -> counter resets.
	now = now.Add(time.Minute)
	r4, err := ml.Allow(context.Background(), "auth:1.2.3.4", 2, time.Minute)
	if err != nil || !r4.Allowed || r4.Remaining != 1 {
		t.Fatalf("r4 = %+v, err=%v; want allowed remaining=1 after reset", r4, err)
	}
}

func TestRateLimitMiddlewareHeaders429AndFailOpen(t *testing.T) {
	okHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	wrapped := rateLimitMiddleware(NewMemoryRateLimiter(), "auth", 1, time.Minute, clientIPKey)(okHandler)

	rec1 := httptest.NewRecorder()
	req1 := httptest.NewRequest(http.MethodPost, "/api/auth/login", nil)
	req1.RemoteAddr = "10.0.0.1:12345"
	wrapped.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusOK {
		t.Fatalf("first status = %d, want 200", rec1.Code)
	}
	if rec1.Header().Get("X-RateLimit-Limit") != "1" || rec1.Header().Get("X-RateLimit-Remaining") != "0" {
		t.Fatalf("unexpected headers: limit=%q remaining=%q", rec1.Header().Get("X-RateLimit-Limit"), rec1.Header().Get("X-RateLimit-Remaining"))
	}

	rec2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodPost, "/api/auth/login", nil)
	req2.RemoteAddr = "10.0.0.1:12345"
	wrapped.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusTooManyRequests {
		t.Fatalf("second status = %d, want 429", rec2.Code)
	}
	if rec2.Header().Get("Retry-After") == "" {
		t.Fatal("expected Retry-After header on 429")
	}
	var env httputil.ErrorResponse
	if err := json.Unmarshal(rec2.Body.Bytes(), &env); err != nil {
		t.Fatalf("decode 429 error: %v", err)
	}
	if env.Error.Code != "RATE_LIMITED" {
		t.Fatalf("error code = %q, want RATE_LIMITED", env.Error.Code)
	}

	// Backend error fails open instead of breaking traffic.
	failOpen := rateLimitMiddleware(failingLimiter{}, "auth", 1, time.Minute, clientIPKey)(okHandler)
	rec3 := httptest.NewRecorder()
	failOpen.ServeHTTP(rec3, httptest.NewRequest(http.MethodPost, "/api/auth/login", nil))
	if rec3.Code != http.StatusOK {
		t.Fatalf("fail-open status = %d, want 200", rec3.Code)
	}
}

func TestWebhookExemptFromRateLimiting(t *testing.T) {
	signer, err := auth.NewSigner("test-secret", time.Hour)
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}
	s := &Server{
		cfg: config.Config{
			RateLimitEnabled:       true,
			RateLimitAuthPerMin:    1,
			RateLimitOrdersPerMin:  1,
			RateLimitSupportPerMin: 1,
		},
		jwtSigner:   signer,
		rateLimiter: NewMemoryRateLimiter(),
		paymentsSvc: payments.NewService(nil, "whsec_test", nil),
	}
	h := s.RegisterRoutes()

	for i := 0; i < 5; i++ {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/payments/webhook", strings.NewReader(`{}`))
		h.ServeHTTP(rec, req)
		if rec.Code == http.StatusTooManyRequests {
			t.Fatalf("webhook request %d was rate-limited (429); webhooks must be exempt", i+1)
		}
	}
}
