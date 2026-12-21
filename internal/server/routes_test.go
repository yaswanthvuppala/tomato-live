package server

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"tomato-live/internal/database"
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
