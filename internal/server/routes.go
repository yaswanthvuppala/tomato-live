package server

import (
	"net/http"
	"time"

	"tomato-live/internal/auth"
	"tomato-live/internal/database"
	"tomato-live/internal/httputil"
)

// RegisterRoutes wires all HTTP endpoints and wraps the mux in the global middleware stack:
// requestID -> logging -> recover -> cors -> mux.
func (s *Server) RegisterRoutes() http.Handler {
	mux := http.NewServeMux()

	var limiter RateLimiter
	if s.cfg.RateLimitEnabled {
		limiter = s.rateLimiter
	}
	rl := func(bucket string, limit int, keyFn func(*http.Request) string, next http.Handler) http.Handler {
		if limiter == nil || limit <= 0 {
			return next
		}
		return rateLimitMiddleware(limiter, bucket, limit, time.Minute, keyFn)(next)
	}

	// Exact root match ("GET /{$}") so unknown paths return 404 instead of 200.
	mux.HandleFunc("GET /{$}", s.HelloWorldHandler)
	mux.HandleFunc("GET /health", s.healthHandler)
	mux.HandleFunc("GET /docs", s.HandleDocsUI)
	mux.HandleFunc("GET /docs/openapi.yaml", s.HandleOpenAPISpec)

	if s.authSvc != nil && s.jwtSigner != nil {
		mux.Handle("POST /api/auth/register", rl("auth", s.cfg.RateLimitAuthPerMin, clientIPKey, http.HandlerFunc(s.authSvc.HandleRegister)))
		mux.Handle("POST /api/auth/login", rl("auth", s.cfg.RateLimitAuthPerMin, clientIPKey, http.HandlerFunc(s.authSvc.HandleLogin)))

		if s.cfg.EnableEvalHooks {
			mux.HandleFunc("POST /api/eval/actors", s.authSvc.HandleEvalActors)
		}
	}

	if s.ordersSvc != nil && s.jwtSigner != nil {
		// Public catalog reads
		mux.HandleFunc("GET /api/restaurants", s.ordersSvc.HandleListRestaurants)
		mux.HandleFunc("GET /api/restaurants/{id}/menu", s.ordersSvc.HandleListMenu)

		// Restaurant / admin catalog writes
		mux.Handle("POST /api/restaurants",
			auth.RequireAuth(s.jwtSigner,
				auth.RequireRole(auth.RoleRestaurant, auth.RoleAdmin)(
					http.HandlerFunc(s.ordersSvc.HandleCreateRestaurant),
				),
			),
		)
		mux.Handle("POST /api/restaurants/{id}/menu",
			auth.RequireAuth(s.jwtSigner,
				auth.RequireRole(auth.RoleRestaurant, auth.RoleAdmin)(
					http.HandlerFunc(s.ordersSvc.HandleCreateMenuItem),
				),
			),
		)

		// Order lifecycle & reads
		mux.Handle("POST /api/orders",
			auth.RequireAuth(s.jwtSigner,
				auth.RequireRole(auth.RoleCustomer)(
					rl("orders", s.cfg.RateLimitOrdersPerMin, userOrIPKey, http.HandlerFunc(s.ordersSvc.HandleCreateOrder)),
				),
			),
		)
		mux.Handle("POST /api/orders/{id}/status",
			auth.RequireAuth(s.jwtSigner, http.HandlerFunc(s.ordersSvc.HandleTransitionStatus)),
		)
		mux.Handle("GET /api/orders/{id}",
			auth.RequireAuth(s.jwtSigner, http.HandlerFunc(s.ordersSvc.HandleGetOrder)),
		)
		mux.Handle("GET /api/orders/{id}/history",
			auth.RequireAuth(s.jwtSigner, http.HandlerFunc(s.ordersSvc.HandleGetOrderHistory)),
		)
	}

	if s.ridersSvc != nil && s.jwtSigner != nil {
		mux.Handle("PATCH /api/riders/{id}/status",
			auth.RequireAuth(s.jwtSigner,
				auth.RequireRole(auth.RoleRider, auth.RoleAdmin)(
					http.HandlerFunc(s.ridersSvc.HandleUpdateStatus),
				),
			),
		)
		mux.Handle("POST /api/riders/{id}/location",
			auth.RequireAuth(s.jwtSigner,
				auth.RequireRole(auth.RoleRider)(
					rl("location", s.cfg.RateLimitLocationPerMin, riderOrIPKey, http.HandlerFunc(s.ridersSvc.HandleUpdateLocation)),
				),
			),
		)
	}

	if s.dispatchSvc != nil && s.jwtSigner != nil {
		mux.Handle("GET /api/riders/{id}/offers",
			auth.RequireAuth(s.jwtSigner,
				auth.RequireRole(auth.RoleRider, auth.RoleAdmin)(
					http.HandlerFunc(s.dispatchSvc.HandleListOffers),
				),
			),
		)
		mux.Handle("POST /api/riders/{id}/offers/{offerId}/reject",
			auth.RequireAuth(s.jwtSigner,
				auth.RequireRole(auth.RoleRider)(
					http.HandlerFunc(s.dispatchSvc.HandleRejectOffer),
				),
			),
		)
		mux.Handle("POST /api/riders/{id}/offers/{offerId}/accept",
			auth.RequireAuth(s.jwtSigner,
				auth.RequireRole(auth.RoleRider)(
					http.HandlerFunc(s.dispatchSvc.HandleAcceptOffer),
				),
			),
		)
		mux.Handle("GET /api/ops/surge",
			auth.RequireAuth(s.jwtSigner,
				auth.RequireRole(auth.RoleAdmin)(
					http.HandlerFunc(s.dispatchSvc.HandleGetSurge),
				),
			),
		)
	}

	if s.trackingSvc != nil && s.jwtSigner != nil {
		mux.Handle("GET /api/orders/{id}/track",
			auth.RequireAuth(s.jwtSigner,
				rl("track", s.cfg.RateLimitTrackPerMin, userOrIPKey, http.HandlerFunc(s.trackingSvc.HandleTrackOrder)),
			),
		)
	}

	if s.paymentsSvc != nil {
		// Exact locked webhook path: authenticated strictly by raw-body HMAC X-Signature (NO JWT, NO rate limit).
		mux.HandleFunc("POST /api/payments/webhook", s.paymentsSvc.HandleWebhook)
	}

	if s.supportSvc != nil && s.jwtSigner != nil {
		mux.Handle("POST /api/support/ask",
			auth.RequireAuth(s.jwtSigner,
				rl("support", s.cfg.RateLimitSupportPerMin, userOrIPKey, http.HandlerFunc(s.supportSvc.HandleAsk)),
			),
		)
	}

	// logging wraps recover so recovered panics are logged with status 500.
	return requestIDMiddleware(loggingMiddleware(recoverMiddleware(s.corsMiddleware(mux))))
}

func (s *Server) corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS, PATCH")
		w.Header().Set("Access-Control-Allow-Headers", "Accept, Authorization, Content-Type, X-CSRF-Token, Idempotency-Key, X-Signature, X-Request-ID")
		w.Header().Set("Access-Control-Expose-Headers", "X-Request-ID, X-Idempotent-Replay, X-RateLimit-Limit, X-RateLimit-Remaining, X-RateLimit-Reset, Retry-After")
		w.Header().Set("Access-Control-Allow-Credentials", "false")

		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}

		next.ServeHTTP(w, r)
	})
}

func (s *Server) HelloWorldHandler(w http.ResponseWriter, r *http.Request) {
	httputil.WriteJSON(w, http.StatusOK, map[string]string{"message": "Hello World"})
}

func (s *Server) healthHandler(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		httputil.WriteJSON(w, http.StatusServiceUnavailable, database.HealthStatus{
			Status:   "down",
			Postgres: database.PostgresHealth{Status: "down", Error: "database client is not initialized"},
			Redis:    database.RedisHealth{Status: "down", Error: "redis client is not initialized"},
		})
		return
	}

	status := s.db.Health(r.Context())
	code := http.StatusOK
	if status.Status != "up" {
		code = http.StatusServiceUnavailable
	}
	httputil.WriteJSON(w, code, status)
}
