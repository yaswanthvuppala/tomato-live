package config

import (
	"strings"
	"testing"
	"time"
)

func mapLookup(values map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		v, ok := values[key]
		return v, ok
	}
}

func validEnv() map[string]string {
	return map[string]string{
		"DATABASE_URL":   "postgres://tomato:secret@localhost:5432/tomato_live?sslmode=disable",
		"REDIS_URL":      "redis://localhost:6379/0",
		"JWT_SECRET":     "test-jwt-secret",
		"WEBHOOK_SECRET": "whsec_test",
	}
}

func TestLoadDefaults(t *testing.T) {
	cfg, err := load(mapLookup(validEnv()))
	if err != nil {
		t.Fatalf("expected valid config, got error: %v", err)
	}

	if cfg.AppEnv != "local" {
		t.Errorf("AppEnv = %q, want %q", cfg.AppEnv, "local")
	}
	if cfg.Port != 8080 {
		t.Errorf("Port = %d, want 8080", cfg.Port)
	}
	if cfg.EnableEvalHooks {
		t.Errorf("EnableEvalHooks = true, want false when unset")
	}
	if cfg.LLMAPIKey != "" {
		t.Errorf("LLMAPIKey = %q, want empty", cfg.LLMAPIKey)
	}
	if cfg.DBMaxConns != 25 || cfg.DBMinConns != 5 {
		t.Errorf("pool conns = (%d, %d), want (25, 5)", cfg.DBMaxConns, cfg.DBMinConns)
	}
	if cfg.DBMaxConnLifetime != time.Hour || cfg.DBMaxConnIdleTime != 15*time.Minute || cfg.DBHealthCheckPeriod != 30*time.Second {
		t.Errorf("unexpected pool durations: %+v", cfg)
	}
	if !cfg.RateLimitEnabled || cfg.RateLimitAuthPerMin != 20 || cfg.RateLimitOrdersPerMin != 30 || cfg.RateLimitLocationPerMin != 30 || cfg.RateLimitSupportPerMin != 20 || cfg.RateLimitTrackPerMin != 10 {
		t.Errorf("unexpected rate limit defaults: %+v", cfg)
	}
	if !cfg.EnableBatching || cfg.MaxBatchPickupKm != 1.5 || cfg.MaxBatchDetourKm != 2.0 || cfg.MaxBatchExtraETASec != 600 || cfg.BatchBonusKm != 0.5 {
		t.Errorf("unexpected batching defaults: %+v", cfg)
	}
}

func TestLoadOverrides(t *testing.T) {
	env := validEnv()
	env["APP_ENV"] = "production"
	env["PORT"] = "9090"
	env["DATABASE_URL"] = "postgresql://user:pass@db:5432/app"
	env["REDIS_URL"] = "rediss://cache:6380/1"
	env["ENABLE_EVAL_HOOKS"] = "true"
	env["LLM_API_KEY"] = "sk-test"
	env["DB_MAX_CONNS"] = "40"
	env["DB_MIN_CONNS"] = "10"
	env["DB_MAX_CONN_LIFETIME"] = "30m"
	env["DB_MAX_CONN_IDLE_TIME"] = "5m"
	env["DB_HEALTH_CHECK_PERIOD"] = "10s"

	cfg, err := load(mapLookup(env))
	if err != nil {
		t.Fatalf("expected valid config, got error: %v", err)
	}

	if cfg.AppEnv != "production" || cfg.Port != 9090 || !cfg.EnableEvalHooks || cfg.LLMAPIKey != "sk-test" {
		t.Errorf("unexpected overrides: %+v", cfg)
	}
	if cfg.DBMaxConns != 40 || cfg.DBMinConns != 10 {
		t.Errorf("pool conns = (%d, %d), want (40, 10)", cfg.DBMaxConns, cfg.DBMinConns)
	}
	if cfg.DBMaxConnLifetime != 30*time.Minute || cfg.DBMaxConnIdleTime != 5*time.Minute || cfg.DBHealthCheckPeriod != 10*time.Second {
		t.Errorf("unexpected durations: %+v", cfg)
	}
}

func TestLoadMissingRequiredAggregatesErrors(t *testing.T) {
	_, err := load(mapLookup(map[string]string{}))
	if err == nil {
		t.Fatal("expected error for empty env, got nil")
	}

	msg := err.Error()
	for _, want := range []string{"DATABASE_URL", "REDIS_URL", "JWT_SECRET", "WEBHOOK_SECRET"} {
		if !strings.Contains(msg, want) {
			t.Errorf("expected error to mention %s, got: %s", want, msg)
		}
	}
}

func TestLoadInvalidValues(t *testing.T) {
	tests := []struct {
		name    string
		key     string
		val     string
		wantErr string
	}{
		{"port non-numeric", "PORT", "abc", "PORT"},
		{"port out of range", "PORT", "70000", "PORT"},
		{"db bad scheme", "DATABASE_URL", "mysql://localhost:3306/db", "DATABASE_URL"},
		{"db missing host", "DATABASE_URL", "postgres:///db", "DATABASE_URL"},
		{"redis bad scheme", "REDIS_URL", "http://localhost:6379", "REDIS_URL"},
		{"bool invalid", "ENABLE_EVAL_HOOKS", "maybe", "ENABLE_EVAL_HOOKS"},
		{"min > max conns", "DB_MIN_CONNS", "30", "DB_MIN_CONNS"},
		{"zero max conns", "DB_MAX_CONNS", "0", "DB_MAX_CONNS"},
		{"negative lifetime", "DB_MAX_CONN_LIFETIME", "-5s", "DB_MAX_CONN_LIFETIME"},
		{"bad idle duration", "DB_MAX_CONN_IDLE_TIME", "forever", "DB_MAX_CONN_IDLE_TIME"},
		{"zero health period", "DB_HEALTH_CHECK_PERIOD", "0s", "DB_HEALTH_CHECK_PERIOD"},
		{"zero avg speed", "AVG_SPEED_KMH", "0", "AVG_SPEED_KMH"},
		{"negative avg speed", "AVG_SPEED_KMH", "-12", "AVG_SPEED_KMH"},
		{"invalid avg speed", "AVG_SPEED_KMH", "fast", "AVG_SPEED_KMH"},
		{"invalid rate limit bool", "RATE_LIMIT_ENABLED", "yep", "RATE_LIMIT_ENABLED"},
		{"zero auth rate limit", "RATE_LIMIT_AUTH_PER_MIN", "0", "RATE_LIMIT_AUTH_PER_MIN"},
		{"negative batch pickup", "MAX_BATCH_PICKUP_KM", "-1", "MAX_BATCH_PICKUP_KM"},
		{"zero batch detour", "MAX_BATCH_DETOUR_KM", "0", "MAX_BATCH_DETOUR_KM"},
		{"negative batch bonus", "BATCH_BONUS_KM", "-0.1", "BATCH_BONUS_KM"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env := validEnv()
			env[tc.key] = tc.val
			_, err := load(mapLookup(env))
			if err == nil {
				t.Fatalf("expected error for %s=%q, got nil", tc.key, tc.val)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("error %q does not contain %q", err.Error(), tc.wantErr)
			}
		})
	}
}
