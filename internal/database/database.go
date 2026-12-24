package database

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"tomato-live/internal/config"
)

const (
	connectTimeout = 5 * time.Second
	redisIOTimeout = 3 * time.Second
	healthTimeout  = 2 * time.Second
)

// Client bundles Tomato Live's concurrency-safe PostgreSQL pool and Redis client.
type Client struct {
	pool  *pgxpool.Pool
	redis *redis.Client
}

// HealthStatus is the structured JSON payload returned by GET /health.
type HealthStatus struct {
	Status   string         `json:"status"`
	Postgres PostgresHealth `json:"postgres"`
	Redis    RedisHealth    `json:"redis"`
}

// PostgresHealth describes PostgreSQL reachability and pgxpool statistics.
type PostgresHealth struct {
	Status            string `json:"status"`
	LatencyMs         int64  `json:"latency_ms"`
	TotalConns        int32  `json:"total_conns"`
	AcquiredConns     int32  `json:"acquired_conns"`
	IdleConns         int32  `json:"idle_conns"`
	ConstructingConns int32  `json:"constructing_conns"`
	MaxConns          int32  `json:"max_conns"`
	Error             string `json:"error,omitempty"`
}

// RedisHealth describes Redis reachability and connection pool statistics.
type RedisHealth struct {
	Status     string `json:"status"`
	LatencyMs  int64  `json:"latency_ms"`
	TotalConns uint32 `json:"total_conns"`
	IdleConns  uint32 `json:"idle_conns"`
	StaleConns uint32 `json:"stale_conns"`
	Error      string `json:"error,omitempty"`
}

// New initializes tuned pgxpool and go-redis clients and pings both dependencies.
// If any step fails, resources opened earlier in this call are closed cleanly.
func New(ctx context.Context, cfg config.Config) (*Client, error) {
	poolCfg, err := pgxpool.ParseConfig(cfg.DatabaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse postgres config: %w", err)
	}
	poolCfg.MaxConns = cfg.DBMaxConns
	poolCfg.MinConns = cfg.DBMinConns
	poolCfg.MaxConnLifetime = cfg.DBMaxConnLifetime
	poolCfg.MaxConnIdleTime = cfg.DBMaxConnIdleTime
	poolCfg.HealthCheckPeriod = cfg.DBHealthCheckPeriod
	poolCfg.ConnConfig.ConnectTimeout = connectTimeout

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("create postgres pool: %w", err)
	}

	pgPingCtx, pgCancel := context.WithTimeout(ctx, connectTimeout)
	defer pgCancel()
	if err := pool.Ping(pgPingCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}

	redisOpts, err := redis.ParseURL(cfg.RedisURL)
	if err != nil {
		pool.Close()
		return nil, fmt.Errorf("parse redis url: %w", err)
	}
	redisOpts.DialTimeout = connectTimeout
	redisOpts.ReadTimeout = redisIOTimeout
	redisOpts.WriteTimeout = redisIOTimeout

	rdb := redis.NewClient(redisOpts)
	rdPingCtx, rdCancel := context.WithTimeout(ctx, connectTimeout)
	defer rdCancel()
	if err := rdb.Ping(rdPingCtx).Err(); err != nil {
		_ = rdb.Close()
		pool.Close()
		return nil, fmt.Errorf("ping redis: %w", err)
	}

	return &Client{
		pool:  pool,
		redis: rdb,
	}, nil
}

// Pool returns the underlying concurrency-safe PostgreSQL connection pool.
func (c *Client) Pool() *pgxpool.Pool {
	if c == nil {
		return nil
	}
	return c.pool
}

// Redis returns the underlying concurrency-safe Redis client.
func (c *Client) Redis() *redis.Client {
	if c == nil {
		return nil
	}
	return c.redis
}

// Health pings PostgreSQL and Redis independently using bounded timeouts.
// It never terminates the process on transient errors.
func (c *Client) Health(ctx context.Context) HealthStatus {
	status := HealthStatus{
		Status:   "down",
		Postgres: checkPostgres(ctx, c.Pool()),
		Redis:    checkRedis(ctx, c.Redis()),
	}
	if status.Postgres.Status == "up" && status.Redis.Status == "up" {
		status.Status = "up"
	}
	return status
}

// ClosePostgres closes the PostgreSQL connection pool. Safe to call multiple times or on a nil Client.
func (c *Client) ClosePostgres() {
	if c == nil || c.pool == nil {
		return
	}
	c.pool.Close()
	c.pool = nil
}

// CloseRedis closes the Redis client pool. Safe to call multiple times or on a nil Client.
func (c *Client) CloseRedis() error {
	if c == nil || c.redis == nil {
		return nil
	}
	err := c.redis.Close()
	c.redis = nil
	return err
}

// Close releases PostgreSQL and Redis resources. Safe to call multiple times or on a nil Client.
func (c *Client) Close() error {
	if c == nil {
		return nil
	}
	c.ClosePostgres()
	return c.CloseRedis()
}

func checkPostgres(ctx context.Context, pool *pgxpool.Pool) PostgresHealth {
	if pool == nil {
		return PostgresHealth{Status: "down", Error: "postgres pool is not initialized"}
	}

	pingCtx, cancel := context.WithTimeout(ctx, healthTimeout)
	defer cancel()

	start := time.Now()
	err := pool.Ping(pingCtx)
	latencyMs := time.Since(start).Milliseconds()

	stats := pool.Stat()
	res := PostgresHealth{
		Status:            "up",
		LatencyMs:         latencyMs,
		TotalConns:        stats.TotalConns(),
		AcquiredConns:     stats.AcquiredConns(),
		IdleConns:         stats.IdleConns(),
		ConstructingConns: stats.ConstructingConns(),
		MaxConns:          stats.MaxConns(),
	}
	if err != nil {
		res.Status = "down"
		res.Error = err.Error()
	}
	return res
}

func checkRedis(ctx context.Context, rdb *redis.Client) RedisHealth {
	if rdb == nil {
		return RedisHealth{Status: "down", Error: "redis client is not initialized"}
	}

	pingCtx, cancel := context.WithTimeout(ctx, healthTimeout)
	defer cancel()

	start := time.Now()
	err := rdb.Ping(pingCtx).Err()
	latencyMs := time.Since(start).Milliseconds()

	stats := rdb.PoolStats()
	res := RedisHealth{
		Status:     "up",
		LatencyMs:  latencyMs,
		TotalConns: stats.TotalConns,
		IdleConns:  stats.IdleConns,
		StaleConns: stats.StaleConns,
	}
	if err != nil {
		res.Status = "down"
		res.Error = err.Error()
	}
	return res
}
