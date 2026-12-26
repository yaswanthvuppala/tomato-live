package server

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"tomato-live/internal/auth"
	"tomato-live/internal/httputil"
)

// RateLimitResult captures the outcome of a single fixed-window rate-limit check.
type RateLimitResult struct {
	Allowed   bool
	Limit     int
	Remaining int
	ResetAt   time.Time
}

// RateLimiter checks and increments a per-key counter within a fixed window.
type RateLimiter interface {
	Allow(ctx context.Context, key string, limit int, window time.Duration) (RateLimitResult, error)
}

// Atomic Redis fixed-window Lua script:
// INCR key; set PEXPIRE only when count == 1 so concurrent callers never leave an immortal key; return {count, pttl}.
var fixedWindowLua = redis.NewScript(`
local current = redis.call("INCR", KEYS[1])
if current == 1 then
	redis.call("PEXPIRE", KEYS[1], ARGV[1])
end
local pttl = redis.call("PTTL", KEYS[1])
if pttl < 0 then
	redis.call("PEXPIRE", KEYS[1], ARGV[1])
	pttl = tonumber(ARGV[1])
end
return {current, pttl}
`)

// RedisRateLimiter implements distributed fixed-window rate limiting using an atomic Redis Lua script.
type RedisRateLimiter struct {
	rdb *redis.Client
	now func() time.Time
}

// NewRedisRateLimiter constructs a Redis-backed RateLimiter.
func NewRedisRateLimiter(rdb *redis.Client) *RedisRateLimiter {
	return &RedisRateLimiter{
		rdb: rdb,
		now: time.Now,
	}
}

// Allow increments key atomically in Redis and returns remaining quota and window reset time.
func (rl *RedisRateLimiter) Allow(ctx context.Context, key string, limit int, window time.Duration) (RateLimitResult, error) {
	if limit <= 0 || window <= 0 {
		return RateLimitResult{Allowed: true, Limit: limit}, nil
	}
	res, err := fixedWindowLua.Run(ctx, rl.rdb, []string{"rl:" + key}, window.Milliseconds()).Slice()
	if err != nil {
		return RateLimitResult{}, fmt.Errorf("redis rate limit script: %w", err)
	}
	if len(res) != 2 {
		return RateLimitResult{}, fmt.Errorf("unexpected redis rate limit response length: %d", len(res))
	}
	count, ok1 := res[0].(int64)
	pttlMs, ok2 := res[1].(int64)
	if !ok1 || !ok2 {
		return RateLimitResult{}, fmt.Errorf("unexpected redis rate limit response types")
	}

	resetAt := rl.now().UTC().Add(time.Duration(pttlMs) * time.Millisecond)
	remaining := limit - int(count)
	if remaining < 0 {
		remaining = 0
	}
	return RateLimitResult{
		Allowed:   count <= int64(limit),
		Limit:     limit,
		Remaining: remaining,
		ResetAt:   resetAt,
	}, nil
}

type memoryWindow struct {
	count   int
	resetAt time.Time
}

// MemoryRateLimiter is a thread-safe in-process fixed-window limiter for tests or Redis-less runs.
type MemoryRateLimiter struct {
	mu      sync.Mutex
	entries map[string]memoryWindow
	now     func() time.Time
}

// NewMemoryRateLimiter constructs an in-memory RateLimiter.
func NewMemoryRateLimiter() *MemoryRateLimiter {
	return &MemoryRateLimiter{
		entries: make(map[string]memoryWindow),
		now:     time.Now,
	}
}

// Allow increments key in memory, rolling over expired windows lazily.
func (ml *MemoryRateLimiter) Allow(ctx context.Context, key string, limit int, window time.Duration) (RateLimitResult, error) {
	if limit <= 0 || window <= 0 {
		return RateLimitResult{Allowed: true, Limit: limit}, nil
	}
	now := ml.now().UTC()

	ml.mu.Lock()
	defer ml.mu.Unlock()

	entry, ok := ml.entries[key]
	if !ok || !now.Before(entry.resetAt) {
		entry = memoryWindow{
			count:   0,
			resetAt: now.Add(window),
		}
	}
	entry.count++
	ml.entries[key] = entry

	// Opportunistic sweep keeps the map bounded under high cardinality.
	if len(ml.entries) > 4096 {
		for k, v := range ml.entries {
			if !now.Before(v.resetAt) {
				delete(ml.entries, k)
			}
		}
	}

	remaining := limit - entry.count
	if remaining < 0 {
		remaining = 0
	}
	return RateLimitResult{
		Allowed:   entry.count <= limit,
		Limit:     limit,
		Remaining: remaining,
		ResetAt:   entry.resetAt,
	}, nil
}

// rateLimitMiddleware enforces per-bucket limits and emits standard X-RateLimit-* / Retry-After headers.
// On transient limiter backend errors it fails open (logs a warning) so a Redis blip does not take down the API.
func rateLimitMiddleware(limiter RateLimiter, bucket string, limit int, window time.Duration, keyFn func(*http.Request) string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		if limiter == nil || limit <= 0 {
			return next
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			actorKey := keyFn(r)
			if actorKey == "" {
				actorKey = "unknown"
			}
			fullKey := bucket + ":" + actorKey

			res, err := limiter.Allow(r.Context(), fullKey, limit, window)
			if err != nil {
				slog.Warn("rate limiter error, failing open", "bucket", bucket, "error", err, "request_id", httputil.RequestID(r.Context()))
				next.ServeHTTP(w, r)
				return
			}

			w.Header().Set("X-RateLimit-Limit", strconv.Itoa(res.Limit))
			w.Header().Set("X-RateLimit-Remaining", strconv.Itoa(res.Remaining))
			w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(res.ResetAt.Unix(), 10))

			if !res.Allowed {
				retrySec := int(math.Ceil(time.Until(res.ResetAt).Seconds()))
				if retrySec < 1 {
					retrySec = 1
				}
				w.Header().Set("Retry-After", strconv.Itoa(retrySec))
				httputil.WriteError(w, r, http.StatusTooManyRequests, "RATE_LIMITED", "rate limit exceeded; please retry later")
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}

func clientIPKey(r *http.Request) string {
	// Behind Caddy, r.RemoteAddr is the Docker bridge IP shared by all callers.
	// Caddy appends the connecting peer IP as the rightmost X-Forwarded-For entry,
	// so scanning from the right avoids trusting spoofed client-supplied prefixes.
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		parts := strings.Split(xff, ",")
		for i := len(parts) - 1; i >= 0; i-- {
			if ip := net.ParseIP(strings.TrimSpace(parts[i])); ip != nil {
				return ip.String()
			}
		}
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err == nil && host != "" {
		return host
	}
	if r.RemoteAddr != "" {
		return r.RemoteAddr
	}
	return "unknown"
}

func userOrIPKey(r *http.Request) string {
	if claims, ok := auth.ClaimsFromContext(r.Context()); ok && claims.Sub != "" {
		return "user:" + claims.Sub
	}
	return "ip:" + clientIPKey(r)
}

func riderOrIPKey(r *http.Request) string {
	if id := r.PathValue("id"); id != "" {
		return "rider:" + id
	}
	return "ip:" + clientIPKey(r)
}
