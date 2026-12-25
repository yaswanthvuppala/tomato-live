package server

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"tomato-live/internal/auth"
	"tomato-live/internal/config"
	"tomato-live/internal/database"
	"tomato-live/internal/httputil"
	"tomato-live/internal/orders"
)

type stubHealthChecker struct {
	status database.HealthStatus
}

func (s stubHealthChecker) Health(ctx context.Context) database.HealthStatus {
	return s.status
}

func TestHandler(t *testing.T) {
	s := &Server{}
	server := httptest.NewServer(s.RegisterRoutes())
	defer server.Close()

	resp, err := http.Get(server.URL + "/")
	if err != nil {
		t.Fatalf("error making request to server: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status OK; got %v", resp.Status)
	}
	if resp.Header.Get("X-Request-ID") == "" {
		t.Errorf("expected X-Request-ID response header to be populated")
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("error reading response body: %v", err)
	}
	expected := `{"message":"Hello World"}`
	if expected != string(body) {
		t.Errorf("expected response body %q; got %q", expected, string(body))
	}
}

func TestUnknownRouteReturns404(t *testing.T) {
	s := &Server{}
	req := httptest.NewRequest(http.MethodGet, "/does-not-exist", nil)
	rec := httptest.NewRecorder()

	s.RegisterRoutes().ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusNotFound)
	}
}

func TestHealthHandler(t *testing.T) {
	tests := []struct {
		name     string
		checker  healthChecker
		wantCode int
		wantStat string
	}{
		{
			name: "healthy returns 200",
			checker: stubHealthChecker{
				status: database.HealthStatus{
					Status:   "up",
					Postgres: database.PostgresHealth{Status: "up"},
					Redis:    database.RedisHealth{Status: "up"},
				},
			},
			wantCode: http.StatusOK,
			wantStat: "up",
		},
		{
			name: "redis down returns 503",
			checker: stubHealthChecker{
				status: database.HealthStatus{
					Status:   "down",
					Postgres: database.PostgresHealth{Status: "up"},
					Redis:    database.RedisHealth{Status: "down", Error: "connection refused"},
				},
			},
			wantCode: http.StatusServiceUnavailable,
			wantStat: "down",
		},
		{
			name:     "nil checker returns 503",
			checker:  nil,
			wantCode: http.StatusServiceUnavailable,
			wantStat: "down",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := &Server{db: tc.checker}
			req := httptest.NewRequest(http.MethodGet, "/health", nil)
			rec := httptest.NewRecorder()

			s.RegisterRoutes().ServeHTTP(rec, req)

			if rec.Code != tc.wantCode {
				t.Fatalf("status code = %d, want %d", rec.Code, tc.wantCode)
			}
			var got database.HealthStatus
			if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
				t.Fatalf("unmarshal response: %v", err)
			}
			if got.Status != tc.wantStat {
				t.Errorf("status = %q, want %q", got.Status, tc.wantStat)
			}
		})
	}
}

func TestMiddlewareRequestIDAndPanicRecovery(t *testing.T) {
	panicHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic("boom")
	})
	handler := requestIDMiddleware(loggingMiddleware(recoverMiddleware(panicHandler)))

	req := httptest.NewRequest(http.MethodGet, "/panic", nil)
	req.Header.Set("X-Request-ID", "custom-req-99")
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
	if rec.Header().Get("X-Request-ID") != "custom-req-99" {
		t.Fatalf("X-Request-ID = %q, want custom-req-99", rec.Header().Get("X-Request-ID"))
	}

	var errResp httputil.ErrorResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
		t.Fatalf("unmarshal error envelope: %v", err)
	}
	if errResp.Error.Code != "INTERNAL_ERROR" || errResp.Error.RequestID != "custom-req-99" {
		t.Fatalf("unexpected error envelope: %+v", errResp)
	}
}

func TestEvalActorsDisabledReturns404AndProtectedRoutesEnforceAuth(t *testing.T) {
	signer, err := auth.NewSigner("test-secret", time.Hour)
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}

	s := &Server{
		cfg:       config.Config{EnableEvalHooks: false},
		jwtSigner: signer,
		authSvc:   auth.NewService(nil, signer),
		ordersSvc: orders.NewService(nil),
	}
	h := s.RegisterRoutes()

	// Eval hook must be 404 when ENABLE_EVAL_HOOKS=false.
	recEval := httptest.NewRecorder()
	h.ServeHTTP(recEval, httptest.NewRequest(http.MethodPost, "/api/eval/actors", strings.NewReader(`{}`)))
	if recEval.Code != http.StatusNotFound {
		t.Fatalf("POST /api/eval/actors when disabled = %d, want 404", recEval.Code)
	}

	// Missing JWT -> 401.
	rec401 := httptest.NewRecorder()
	h.ServeHTTP(rec401, httptest.NewRequest(http.MethodPost, "/api/orders", strings.NewReader(`{}`)))
	if rec401.Code != http.StatusUnauthorized {
		t.Fatalf("POST /api/orders without JWT = %d, want 401", rec401.Code)
	}

	// Rider token calling customer-only POST /api/orders -> 403.
	riderToken, _ := signer.Sign("550e8400-e29b-41d4-a716-446655440000", auth.RoleRider)
	req403 := httptest.NewRequest(http.MethodPost, "/api/orders", strings.NewReader(`{}`))
	req403.Header.Set("Authorization", "Bearer "+riderToken)
	rec403 := httptest.NewRecorder()
	h.ServeHTTP(rec403, req403)
	if rec403.Code != http.StatusForbidden {
		t.Fatalf("POST /api/orders as rider = %d, want 403", rec403.Code)
	}
}

func TestDocsEndpoints(t *testing.T) {
	s := &Server{}
	h := s.RegisterRoutes()

	// GET /docs returns 200 text/html with offline YAML fallback link.
	recHTML := httptest.NewRecorder()
	h.ServeHTTP(recHTML, httptest.NewRequest(http.MethodGet, "/docs", nil))
	if recHTML.Code != http.StatusOK {
		t.Fatalf("GET /docs status = %d, want 200", recHTML.Code)
	}
	if ct := recHTML.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
		t.Fatalf("GET /docs Content-Type = %q, want text/html", ct)
	}
	if !strings.Contains(recHTML.Body.String(), "/docs/openapi.yaml") {
		t.Fatal("GET /docs HTML missing fallback link to /docs/openapi.yaml")
	}

	// GET /docs/openapi.yaml returns 200 and documents every locked contract path.
	recYAML := httptest.NewRecorder()
	h.ServeHTTP(recYAML, httptest.NewRequest(http.MethodGet, "/docs/openapi.yaml", nil))
	if recYAML.Code != http.StatusOK {
		t.Fatalf("GET /docs/openapi.yaml status = %d, want 200", recYAML.Code)
	}
	if ct := recYAML.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/yaml") {
		t.Fatalf("GET /docs/openapi.yaml Content-Type = %q, want application/yaml", ct)
	}
	spec := recYAML.Body.String()
	requiredPaths := []string{
		"/health:",
		"/api/auth/register:",
		"/api/auth/login:",
		"/api/eval/actors:",
		"/api/restaurants:",
		"/api/restaurants/{id}/menu:",
		"/api/orders:",
		"/api/orders/{id}:",
		"/api/orders/{id}/history:",
		"/api/orders/{id}/status:",
		"/api/orders/{id}/track:",
		"/api/riders/{id}/status:",
		"/api/riders/{id}/location:",
		"/api/riders/{id}/offers:",
		"/api/riders/{id}/offers/{offerId}/accept:",
		"/api/riders/{id}/offers/{offerId}/reject:",
		"/api/payments/webhook:",
		"/api/support/ask:",
		"/api/ops/surge:",
	}
	for _, p := range requiredPaths {
		if !strings.Contains(spec, p) {
			t.Errorf("openapi.yaml missing documented path %s", p)
		}
	}
}
