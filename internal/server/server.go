package server

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"tomato-live/internal/auth"
	"tomato-live/internal/config"
	"tomato-live/internal/database"
	"tomato-live/internal/dispatch"
	"tomato-live/internal/orders"
	"tomato-live/internal/payments"
	"tomato-live/internal/riders"
	"tomato-live/internal/support"
	"tomato-live/internal/tracking"
)

type healthChecker interface {
	Health(ctx context.Context) database.HealthStatus
}

// App bundles the configured HTTP server alongside background workers managed by cmd/api.
type App struct {
	HTTPServer     *http.Server
	RidersService  *riders.Service
	DispatchWorker *dispatch.Worker
	DispatchQueue  *dispatch.RedisQueue
	LocationStore  riders.LocationStore
	TrackingSvc    *tracking.Service
	PaymentsSvc    *payments.Service
	SupportSvc     *support.Service
}

// Server owns HTTP routing and domain service handles for Tomato Live.
type Server struct {
	cfg         config.Config
	db          healthChecker
	jwtSigner   *auth.Signer
	authSvc     *auth.Service
	ordersSvc   *orders.Service
	ridersSvc   *riders.Service
	dispatchSvc *dispatch.Service
	trackingSvc *tracking.Service
	paymentsSvc *payments.Service
	supportSvc  *support.Service
	rateLimiter RateLimiter
}

// NewApp wires all domain services, cross-module hooks, HTTP routes, and background workers.
func NewApp(cfg config.Config, db *database.Client) (*App, error) {
	signer, err := auth.NewSigner(cfg.JWTSecret, 24*time.Hour)
	if err != nil {
		return nil, fmt.Errorf("init jwt signer: %w", err)
	}

	var pool *pgxpool.Pool
	var rdb *redis.Client
	if db != nil {
		pool = db.Pool()
		rdb = db.Redis()
	}

	authSvc := auth.NewService(pool, signer)
	ordersSvc := orders.NewService(pool)

	var locStore riders.LocationStore
	var queue *dispatch.RedisQueue
	var dispatchWorker *dispatch.Worker
	var trackingSvc *tracking.Service
	var rateLimiter RateLimiter
	if rdb != nil {
		locStore = riders.NewRedisLocationStore(rdb)
		queue = dispatch.NewRedisQueue(rdb)
		workerCfg := dispatch.DefaultWorkerConfig()
		workerCfg.Batch = dispatch.BatchConfig{
			Enabled:        cfg.EnableBatching,
			MaxPickupKm:    cfg.MaxBatchPickupKm,
			MaxDetourKm:    cfg.MaxBatchDetourKm,
			MaxExtraETASec: cfg.MaxBatchExtraETASec,
			BonusKm:        cfg.BatchBonusKm,
			AvgSpeedKmh:    cfg.AvgSpeedKmh,
		}
		dispatchWorker = dispatch.NewWorker(pool, locStore, queue, workerCfg)
		trackingSvc = tracking.NewService(pool, rdb, cfg.AvgSpeedKmh)
		if cfg.RateLimitEnabled {
			rateLimiter = NewRedisRateLimiter(rdb)
		}
	} else if cfg.RateLimitEnabled {
		rateLimiter = NewMemoryRateLimiter()
	}

	ridersSvc := riders.NewService(pool, locStore)
	var dispatchSvc *dispatch.Service
	if pool != nil && queue != nil {
		dispatchSvc = dispatch.NewService(pool, locStore, queue)
		ordersSvc.SetDispatchEnqueuer(queue)
	}
	if locStore != nil {
		authSvc.SetRiderSeeder(ridersSvc)
		ordersSvc.SetActiveOrderTracker(ridersSvc)
	}
	if trackingSvc != nil {
		ridersSvc.SetTrackingPublisher(trackingSvc)
		ordersSvc.SetStatusEventPublisher(trackingSvc)
		if dispatchSvc != nil {
			dispatchSvc.SetStatusEventPublisher(trackingSvc)
		}
	}

	var paymentsSvc *payments.Service
	var supportSvc *support.Service
	if pool != nil {
		paymentsSvc = payments.NewService(pool, cfg.WebhookSecret, trackingSvc)
		var llm support.LLMProvider
		if cfg.LLMAPIKey != "" {
			llm = support.NewOpenAICompatibleProvider(cfg.LLMAPIKey, cfg.LLMBaseURL, cfg.LLMModel)
		}
		supportSvc = support.NewService(pool, rdb, llm, cfg.AvgSpeedKmh)
	}

	s := &Server{
		cfg:         cfg,
		db:          db,
		jwtSigner:   signer,
		authSvc:     authSvc,
		ordersSvc:   ordersSvc,
		ridersSvc:   ridersSvc,
		dispatchSvc: dispatchSvc,
		trackingSvc: trackingSvc,
		paymentsSvc: paymentsSvc,
		supportSvc:  supportSvc,
		rateLimiter: rateLimiter,
	}

	httpServer := &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.Port),
		Handler:           s.RegisterRoutes(),
		IdleTimeout:       time.Minute,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      30 * time.Second,
	}

	return &App{
		HTTPServer:     httpServer,
		RidersService:  ridersSvc,
		DispatchWorker: dispatchWorker,
		DispatchQueue:  queue,
		LocationStore:  locStore,
		TrackingSvc:    trackingSvc,
		PaymentsSvc:    paymentsSvc,
		SupportSvc:     supportSvc,
	}, nil
}

// NewServer constructs an *http.Server with explicit timeouts, domain services, and middleware.
// Long-lived SSE endpoints (GET /api/orders/{id}/track) clear WriteTimeout per request
// via http.NewResponseController(w).SetWriteDeadline(time.Time{}).
func NewServer(cfg config.Config, db *database.Client) (*http.Server, error) {
	app, err := NewApp(cfg, db)
	if err != nil {
		return nil, err
	}
	return app.HTTPServer, nil
}
