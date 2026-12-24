package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/joho/godotenv"
)

const (
	defaultAppEnv              = "local"
	defaultPort                = 8080
	defaultDBMaxConns          = int32(25)
	defaultDBMinConns          = int32(5)
	defaultDBMaxConnLifetime   = time.Hour
	defaultDBMaxConnIdleTime   = 15 * time.Minute
	defaultDBHealthCheckPeriod = 30 * time.Second
	defaultAvgSpeedKmh         = 22.0
	defaultLLMBaseURL          = "https://api.openai.com/v1/chat/completions"
	defaultLLMModel            = "gpt-4o-mini"
)

// Config holds all validated runtime configuration for Tomato Live.
type Config struct {
	AppEnv string
	Port   int

	DatabaseURL string
	RedisURL    string

	JWTSecret       string
	WebhookSecret   string
	EnableEvalHooks bool
	LLMAPIKey       string
	LLMBaseURL      string
	LLMModel        string
	AvgSpeedKmh     float64

	DBMaxConns          int32
	DBMinConns          int32
	DBMaxConnLifetime   time.Duration
	DBMaxConnIdleTime   time.Duration
	DBHealthCheckPeriod time.Duration
}

// Load reads an optional .env file (without overriding existing process env vars)
// and returns a validated Config or a joined error listing every invalid setting.
func Load() (Config, error) {
	if err := godotenv.Load(); err != nil && !errors.Is(err, os.ErrNotExist) {
		return Config{}, fmt.Errorf("load .env file: %w", err)
	}
	return load(os.LookupEnv)
}

func load(lookup func(string) (string, bool)) (Config, error) {
	var errs []error
	cfg := Config{
		AppEnv:              defaultAppEnv,
		Port:                defaultPort,
		LLMBaseURL:          defaultLLMBaseURL,
		LLMModel:            defaultLLMModel,
		AvgSpeedKmh:         defaultAvgSpeedKmh,
		DBMaxConns:          defaultDBMaxConns,
		DBMinConns:          defaultDBMinConns,
		DBMaxConnLifetime:   defaultDBMaxConnLifetime,
		DBMaxConnIdleTime:   defaultDBMaxConnIdleTime,
		DBHealthCheckPeriod: defaultDBHealthCheckPeriod,
	}

	if v, ok := lookupTrimmed(lookup, "APP_ENV"); ok {
		cfg.AppEnv = v
	}

	if v, ok := lookupTrimmed(lookup, "PORT"); ok {
		port, err := strconv.Atoi(v)
		if err != nil || port < 1 || port > 65535 {
			errs = append(errs, fmt.Errorf("PORT must be an integer between 1 and 65535, got %q", v))
		} else {
			cfg.Port = port
		}
	}

	if v, ok := lookupTrimmed(lookup, "DATABASE_URL"); !ok {
		errs = append(errs, errors.New("DATABASE_URL is required"))
	} else if err := validateURLScheme(v, "DATABASE_URL", "postgres", "postgresql"); err != nil {
		errs = append(errs, err)
	} else {
		cfg.DatabaseURL = v
	}

	if v, ok := lookupTrimmed(lookup, "REDIS_URL"); !ok {
		errs = append(errs, errors.New("REDIS_URL is required"))
	} else if err := validateURLScheme(v, "REDIS_URL", "redis", "rediss"); err != nil {
		errs = append(errs, err)
	} else {
		cfg.RedisURL = v
	}

	if v, ok := lookupTrimmed(lookup, "JWT_SECRET"); !ok {
		errs = append(errs, errors.New("JWT_SECRET is required"))
	} else {
		cfg.JWTSecret = v
	}

	if v, ok := lookupTrimmed(lookup, "WEBHOOK_SECRET"); !ok {
		errs = append(errs, errors.New("WEBHOOK_SECRET is required"))
	} else {
		cfg.WebhookSecret = v
	}

	if v, ok := lookupTrimmed(lookup, "ENABLE_EVAL_HOOKS"); ok {
		enabled, err := strconv.ParseBool(v)
		if err != nil {
			errs = append(errs, fmt.Errorf("ENABLE_EVAL_HOOKS must be a boolean, got %q", v))
		} else {
			cfg.EnableEvalHooks = enabled
		}
	}

	// LLM_API_KEY is optional; when empty, M7 support uses a deterministic grounded FallbackResponder.
	if v, ok := lookupTrimmed(lookup, "LLM_API_KEY"); ok {
		cfg.LLMAPIKey = v
	}
	if v, ok := lookupTrimmed(lookup, "LLM_BASE_URL"); ok {
		if err := validateURLScheme(v, "LLM_BASE_URL", "http", "https"); err != nil {
			errs = append(errs, err)
		} else {
			cfg.LLMBaseURL = v
		}
	}
	if v, ok := lookupTrimmed(lookup, "LLM_MODEL"); ok {
		cfg.LLMModel = v
	}

	if v, ok := lookupTrimmed(lookup, "AVG_SPEED_KMH"); ok {
		speed, err := strconv.ParseFloat(v, 64)
		if err != nil || speed <= 0 {
			errs = append(errs, fmt.Errorf("AVG_SPEED_KMH must be a positive number, got %q", v))
		} else {
			cfg.AvgSpeedKmh = speed
		}
	}

	if v, err := parseInt32Env(lookup, "DB_MAX_CONNS", cfg.DBMaxConns); err != nil {
		errs = append(errs, err)
	} else if v < 1 {
		errs = append(errs, fmt.Errorf("DB_MAX_CONNS must be >= 1, got %d", v))
	} else {
		cfg.DBMaxConns = v
	}

	if v, err := parseInt32Env(lookup, "DB_MIN_CONNS", cfg.DBMinConns); err != nil {
		errs = append(errs, err)
	} else if v < 0 {
		errs = append(errs, fmt.Errorf("DB_MIN_CONNS must be >= 0, got %d", v))
	} else {
		cfg.DBMinConns = v
	}

	if cfg.DBMinConns > cfg.DBMaxConns {
		errs = append(errs, fmt.Errorf("DB_MIN_CONNS (%d) must be <= DB_MAX_CONNS (%d)", cfg.DBMinConns, cfg.DBMaxConns))
	}

	if v, err := parseDurationEnv(lookup, "DB_MAX_CONN_LIFETIME", cfg.DBMaxConnLifetime); err != nil {
		errs = append(errs, err)
	} else {
		cfg.DBMaxConnLifetime = v
	}

	if v, err := parseDurationEnv(lookup, "DB_MAX_CONN_IDLE_TIME", cfg.DBMaxConnIdleTime); err != nil {
		errs = append(errs, err)
	} else {
		cfg.DBMaxConnIdleTime = v
	}

	if v, err := parseDurationEnv(lookup, "DB_HEALTH_CHECK_PERIOD", cfg.DBHealthCheckPeriod); err != nil {
		errs = append(errs, err)
	} else {
		cfg.DBHealthCheckPeriod = v
	}

	if len(errs) > 0 {
		return Config{}, errors.Join(errs...)
	}
	return cfg, nil
}

func lookupTrimmed(lookup func(string) (string, bool), key string) (string, bool) {
	v, ok := lookup(key)
	if !ok {
		return "", false
	}
	v = strings.TrimSpace(v)
	if v == "" {
		return "", false
	}
	return v, true
}

func validateURLScheme(raw, key string, allowed ...string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return fmt.Errorf("%s must be a valid URL with host", key)
	}
	for _, scheme := range allowed {
		if u.Scheme == scheme {
			return nil
		}
	}
	return fmt.Errorf("%s scheme must be one of [%s], got %q", key, strings.Join(allowed, ", "), u.Scheme)
}

func parseInt32Env(lookup func(string) (string, bool), key string, fallback int32) (int32, error) {
	v, ok := lookupTrimmed(lookup, key)
	if !ok {
		return fallback, nil
	}
	n, err := strconv.ParseInt(v, 10, 32)
	if err != nil {
		return 0, fmt.Errorf("%s must be a 32-bit integer, got %q", key, v)
	}
	return int32(n), nil
}

func parseDurationEnv(lookup func(string) (string, bool), key string, fallback time.Duration) (time.Duration, error) {
	v, ok := lookupTrimmed(lookup, key)
	if !ok {
		return fallback, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration (e.g. 30s, 15m, 1h), got %q", key, v)
	}
	return d, nil
}
