package server

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"tomato-live/internal/config"
	"tomato-live/internal/database"
)

type healthChecker interface {
	Health(ctx context.Context) database.HealthStatus
}

// Server owns HTTP routing and dependency handles for Tomato Live.
type Server struct {
	cfg config.Config
	db  healthChecker
}

// NewServer constructs an *http.Server with explicit timeouts and registered routes.
// Long-lived SSE endpoints (Day 4: GET /api/orders/{id}/track) clear WriteTimeout
// per request via http.NewResponseController(w).SetWriteDeadline(time.Time{}).
func NewServer(cfg config.Config, db healthChecker) *http.Server {
	s := &Server{
		cfg: cfg,
		db:  db,
	}

	return &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.Port),
		Handler:           s.RegisterRoutes(),
		IdleTimeout:       time.Minute,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      30 * time.Second,
	}
}
