package dispatch

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	QueueKey = "dispatch:queue"
	RetryKey = "dispatch:retry"
)

// Enqueuer pushes READY order IDs onto the asynchronous dispatch queue.
// Orders never run candidate search inside an HTTP request handler.
type Enqueuer interface {
	Enqueue(ctx context.Context, orderID string) error
}

// RedisQueue implements FIFO dispatch queuing (LIST: LPUSH/BRPOP) and delayed retries (ZSET).
type RedisQueue struct {
	rdb *redis.Client
}

// NewRedisQueue constructs a Redis-backed dispatch queue.
func NewRedisQueue(rdb *redis.Client) *RedisQueue {
	return &RedisQueue{rdb: rdb}
}

// Enqueue pushes orderID to the head of dispatch:queue (LPUSH). Paired with BRPOP, this yields FIFO order.
func (q *RedisQueue) Enqueue(ctx context.Context, orderID string) error {
	if err := q.rdb.LPush(ctx, QueueKey, orderID).Err(); err != nil {
		return fmt.Errorf("redis lpush %s: %w", QueueKey, err)
	}
	return nil
}

// Pop blocks up to timeout waiting for the next orderID via BRPOP.
// Returns ("", false, nil) on timeout or context cancellation so the worker can check ctx.Done().
func (q *RedisQueue) Pop(ctx context.Context, timeout time.Duration) (string, bool, error) {
	vals, err := q.rdb.BRPop(ctx, timeout, QueueKey).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return "", false, nil
		}
		return "", false, fmt.Errorf("redis brpop %s: %w", QueueKey, err)
	}
	if len(vals) != 2 {
		return "", false, nil
	}
	return vals[1], true, nil
}

// ScheduleRetry places orderID in the delayed ZSET dispatch:retry scored by due Unix milliseconds.
func (q *RedisQueue) ScheduleRetry(ctx context.Context, orderID string, delay time.Duration) error {
	dueMs := time.Now().Add(delay).UnixMilli()
	if err := q.rdb.ZAdd(ctx, RetryKey, redis.Z{
		Score:  float64(dueMs),
		Member: orderID,
	}).Err(); err != nil {
		return fmt.Errorf("redis zadd %s: %w", RetryKey, err)
	}
	return nil
}

// PromoteDueRetries moves up to limit due entries from dispatch:retry back onto dispatch:queue.
// Checking ZREM == 1 ensures concurrent workers never promote the same order twice.
func (q *RedisQueue) PromoteDueRetries(ctx context.Context, now time.Time, limit int64) (int, error) {
	due, err := q.rdb.ZRangeByScore(ctx, RetryKey, &redis.ZRangeBy{
		Min:   "-inf",
		Max:   strconv.FormatInt(now.UnixMilli(), 10),
		Count: limit,
	}).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return 0, nil
		}
		return 0, fmt.Errorf("redis zrangebyscore %s: %w", RetryKey, err)
	}

	promoted := 0
	for _, orderID := range due {
		removed, err := q.rdb.ZRem(ctx, RetryKey, orderID).Result()
		if err != nil {
			return promoted, fmt.Errorf("redis zrem %s: %w", RetryKey, err)
		}
		if removed != 1 {
			continue // another worker already promoted this entry
		}
		if err := q.Enqueue(ctx, orderID); err != nil {
			return promoted, err
		}
		promoted++
	}
	return promoted, nil
}
