package server

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"tomato-live/internal/auth"
	"tomato-live/internal/config"
	"tomato-live/internal/database"
	"tomato-live/internal/orders"
)

type healthChecker interface {
	Health(ctx context.Context) database.HealthStatus
}

// Server owns HTTP routing and domain service handles for Tomato Live.
type Server struct {
	cfg       config.Config
	db        healthChecker
	jwtSigner *auth.Signer
	authSvc   *auth.Service
	ordersSvc *orders.Service
}

// NewServer constructs an *http.Server with explicit timeouts, domain services, and middleware.
// Long-lived SSE endpoints (Day 4: GET /api/orders/{id}/track) clear WriteTimeout
// per request via http.NewResponseController(w).SetWriteDeadline(time.Time{}).
func NewServer(cfg config.Config, db *database.Client) (*http.Server, error) {
	signer, err := auth.NewSigner(cfg.JWTSecret, 24*time.Hour)
	if err != nil {
		return nil, fmt.Errorf("init jwt signer: %w", err)
	}

	var pool *pgxpool.Pool
	if db != nil {
		pool = db.Pool()
	}

	s := &Server{
		cfg:       cfg,
		db:        db,
		jwtSigner: signer,
		authSvc:   auth.NewService(pool, signer),
		ordersSvc: orders.NewService(pool),
	}

	return &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.Port),
		Handler:           s.RegisterRoutes(),
		IdleTimeout:       time.Minute,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      30 * time.Second,
	}, nil
}
