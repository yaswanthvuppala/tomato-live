package payments

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"tomato-live/internal/httputil"
)

const (
	MaxWebhookBytes = 1 << 20 // 1 MiB
	maxPastAgeSec   = 300     // reject signatures older than 5 minutes
	maxFutureSec    = 60      // reject signatures more than 60 seconds in the future

	EventPaymentSucceeded = "payment.succeeded"
	EventPaymentFailed    = "payment.failed"
	pgErrForeignKey       = "23503"
)

var (
	ErrInvalidSignature   = errors.New("invalid webhook signature")
	ErrSignatureExpired   = errors.New("webhook signature timestamp outside replay window")
	ErrValidation         = errors.New("validation error")
	ErrNotFound           = errors.New("order not found")
	ErrAmountMismatch     = errors.New("webhook amount does not match order total_paise")
	ErrOrderStateConflict = errors.New("order state cannot accept payment confirmation")
)

// StatusEventPublisher broadcasts order status transitions to M5 live tracking.
type StatusEventPublisher interface {
	PublishStatusEvent(ctx context.Context, orderID, status string, riderID *string, updatedAt time.Time) error
}

// WebhookPayload matches the locked POST /api/payments/webhook contract.
// data.amount uses exact integer minor units (paise) matching orders.total_paise.
type WebhookPayload struct {
	ID   string      `json:"id"`
	Type string      `json:"type"`
	Data WebhookData `json:"data"`
}

// WebhookData carries payment settlement identifiers and minor-unit integer amount.
type WebhookData struct {
	OrderID string `json:"order_id"`
	Amount  int64  `json:"amount"`
}

// WebhookResult is the JSON body returned on HTTP 200 webhook responses.
type WebhookResult struct {
	Status  string `json:"status"`
	EventID string `json:"event_id,omitempty"`
	OrderID string `json:"order_id,omitempty"`
}

// Service implements M6 signed webhook verification, replay/dedup guards, and settlement transactions.
type Service struct {
	pool            *pgxpool.Pool
	webhookSecret   string
	statusPublisher StatusEventPublisher
	now             func() time.Time
}

// NewService constructs a payments Service verified against webhookSecret.
func NewService(pool *pgxpool.Pool, webhookSecret string, statusPublisher StatusEventPublisher) *Service {
	return &Service{
		pool:            pool,
		webhookSecret:   webhookSecret,
		statusPublisher: statusPublisher,
		now:             time.Now,
	}
}

// ParseAndVerifySignature validates X-Signature ("t=<unix>,v1=<hex>") against exact rawBody bytes.
// Reading raw bytes BEFORE JSON unmarshaling prevents whitespace or key-reordering signature mismatches,
// and hmac.Equal prevents timing side-channel attacks.
func ParseAndVerifySignature(header string, rawBody []byte, secret string, now time.Time) (time.Time, error) {
	if strings.TrimSpace(header) == "" || strings.TrimSpace(secret) == "" {
		return time.Time{}, ErrInvalidSignature
	}

	var tStr, v1Hex string
	var hasT, hasV1 bool
	for _, part := range strings.Split(header, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			return time.Time{}, ErrInvalidSignature
		}
		k, v, ok := strings.Cut(part, "=")
		if !ok || strings.TrimSpace(v) == "" {
			return time.Time{}, ErrInvalidSignature
		}
		switch strings.TrimSpace(k) {
		case "t":
			if hasT {
				return time.Time{}, ErrInvalidSignature
			}
			tStr = strings.TrimSpace(v)
			hasT = true
		case "v1":
			if hasV1 {
				return time.Time{}, ErrInvalidSignature
			}
			v1Hex = strings.TrimSpace(v)
			hasV1 = true
		default:
			return time.Time{}, ErrInvalidSignature
		}
	}
	if !hasT || !hasV1 {
		return time.Time{}, ErrInvalidSignature
	}

	sigUnix, err := strconv.ParseInt(tStr, 10, 64)
	if err != nil || sigUnix <= 0 {
		return time.Time{}, ErrInvalidSignature
	}

	age := now.UTC().Unix() - sigUnix
	if age > maxPastAgeSec || age < -maxFutureSec {
		return time.Time{}, ErrSignatureExpired
	}

	gotSig, err := hex.DecodeString(v1Hex)
	if err != nil || len(gotSig) != sha256.Size {
		return time.Time{}, ErrInvalidSignature
	}

	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(tStr))
	_, _ = mac.Write([]byte("."))
	_, _ = mac.Write(rawBody)
	wantSig := mac.Sum(nil)

	if !hmac.Equal(gotSig, wantSig) {
		return time.Time{}, ErrInvalidSignature
	}
	return time.Unix(sigUnix, 0).UTC(), nil
}

// ProcessWebhook verifies HMAC on rawBody, deduplicates event_id in processed_webhooks,
// checks exact integer data.amount == orders.total_paise, and updates payments + orders atomically.
func (s *Service) ProcessWebhook(ctx context.Context, rawBody []byte, sigHeader string) (WebhookResult, error) {
	sigTime, err := ParseAndVerifySignature(sigHeader, rawBody, s.webhookSecret, s.now())
	if err != nil {
		return WebhookResult{}, err
	}

	var payload WebhookPayload
	if err := json.Unmarshal(rawBody, &payload); err != nil {
		return WebhookResult{}, fmt.Errorf("%w: invalid JSON body: %v", ErrValidation, err)
	}
	payload.ID = strings.TrimSpace(payload.ID)
	payload.Type = strings.TrimSpace(payload.Type)
	if payload.ID == "" {
		return WebhookResult{}, fmt.Errorf("%w: event id is required", ErrValidation)
	}
	if payload.Type != EventPaymentSucceeded && payload.Type != EventPaymentFailed {
		return WebhookResult{}, fmt.Errorf("%w: unsupported webhook type %q", ErrValidation, payload.Type)
	}
	orderID, err := httputil.ValidateUUID(payload.Data.OrderID)
	if err != nil {
		return WebhookResult{}, fmt.Errorf("%w: invalid data.order_id", ErrValidation)
	}
	if payload.Data.Amount < 0 {
		return WebhookResult{}, fmt.Errorf("%w: data.amount must be >= 0", ErrValidation)
	}

	sum := sha256.Sum256(rawBody)
	payloadSHA := hex.EncodeToString(sum[:])

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return WebhookResult{}, fmt.Errorf("begin webhook tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Step 1: Atomic idempotency/dedup insert using payload.ID as event_id.
	var insertedEventID string
	err = tx.QueryRow(ctx, `
		INSERT INTO processed_webhooks (event_id, provider, event_type, order_id, signature_timestamp, payload_sha256)
		VALUES ($1, 'webhook', $2, $3, $4, $5)
		ON CONFLICT (event_id) DO NOTHING
		RETURNING event_id`,
		payload.ID, payload.Type, orderID, sigTime, payloadSHA,
	).Scan(&insertedEventID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			if err := tx.Commit(ctx); err != nil {
				return WebhookResult{}, fmt.Errorf("commit duplicate webhook tx: %w", err)
			}
			return WebhookResult{Status: "duplicate_ignored"}, nil
		}
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == pgErrForeignKey {
			return WebhookResult{}, ErrNotFound
		}
		return WebhookResult{}, fmt.Errorf("insert processed_webhooks: %w", err)
	}

	// Step 2: Lock order row and verify exact integer minor-unit amount equality (no floats).
	var orderStatus string
	var totalPaise int64
	var riderID *string
	err = tx.QueryRow(ctx, `
		SELECT status, total_paise, rider_id
		FROM orders
		WHERE id = $1
		FOR UPDATE`,
		orderID,
	).Scan(&orderStatus, &totalPaise, &riderID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return WebhookResult{}, ErrNotFound
		}
		return WebhookResult{}, fmt.Errorf("lock order for webhook: %w", err)
	}
	if payload.Data.Amount != totalPaise {
		return WebhookResult{}, fmt.Errorf("%w: got %d, expected %d", ErrAmountMismatch, payload.Data.Amount, totalPaise)
	}

	var updatedAt time.Time
	switch payload.Type {
	case EventPaymentSucceeded:
		if orderStatus != "PENDING_PAYMENT" && orderStatus != "PLACED" {
			return WebhookResult{}, fmt.Errorf("%w: order is currently %s", ErrOrderStateConflict, orderStatus)
		}

		// Step 3a: Upsert payments as SUCCEEDED (storing payload.ID as provider_payment_id if unset).
		if _, err := tx.Exec(ctx, `
			INSERT INTO payments (order_id, provider_payment_id, amount_paise, currency, status, updated_at)
			VALUES ($1, $2, $3, 'INR', 'SUCCEEDED', NOW())
			ON CONFLICT (order_id) DO UPDATE
			SET provider_payment_id = COALESCE(payments.provider_payment_id, EXCLUDED.provider_payment_id),
			    amount_paise = EXCLUDED.amount_paise,
			    status = 'SUCCEEDED',
			    updated_at = NOW()`,
			orderID, payload.ID, totalPaise,
		); err != nil {
			return WebhookResult{}, fmt.Errorf("upsert succeeded payment: %w", err)
		}

		// Step 3b: Conditionally advance PENDING_PAYMENT|PLACED -> ACCEPTED checking RowsAffected() == 1.
		err = tx.QueryRow(ctx, `
			UPDATE orders
			SET status = 'ACCEPTED',
			    placed_at = COALESCE(placed_at, NOW()),
			    accepted_at = COALESCE(accepted_at, NOW()),
			    updated_at = NOW()
			WHERE id = $1 AND status = $2
			RETURNING updated_at`,
			orderID, orderStatus,
		).Scan(&updatedAt)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return WebhookResult{}, ErrOrderStateConflict
			}
			return WebhookResult{}, fmt.Errorf("update order to ACCEPTED: %w", err)
		}

		if _, err := tx.Exec(ctx, `
			INSERT INTO order_status_history (order_id, from_status, to_status, actor_id, actor_role, reason)
			VALUES ($1, $2, 'ACCEPTED', NULL, 'system', 'payment.succeeded webhook')`,
			orderID, orderStatus,
		); err != nil {
			return WebhookResult{}, fmt.Errorf("insert payment succeeded history: %w", err)
		}

	case EventPaymentFailed:
		// Step 4: Upsert payments as FAILED and keep order out of ACCEPTED.
		// Guard against late out-of-order failure webhooks overwriting a SUCCEEDED payment.
		if _, err := tx.Exec(ctx, `
			INSERT INTO payments (order_id, provider_payment_id, amount_paise, currency, status, updated_at)
			VALUES ($1, $2, $3, 'INR', 'FAILED', NOW())
			ON CONFLICT (order_id) DO UPDATE
			SET provider_payment_id = COALESCE(payments.provider_payment_id, EXCLUDED.provider_payment_id),
			    amount_paise = EXCLUDED.amount_paise,
			    status = 'FAILED',
			    updated_at = NOW()
			WHERE payments.status <> 'SUCCEEDED'`,
			orderID, payload.ID, totalPaise,
		); err != nil {
			return WebhookResult{}, fmt.Errorf("upsert failed payment: %w", err)
		}

		if _, err := tx.Exec(ctx, `
			INSERT INTO order_status_history (order_id, from_status, to_status, actor_id, actor_role, reason)
			VALUES ($1, $2, $3, NULL, 'system', 'payment.failed webhook')`,
			orderID, orderStatus, orderStatus,
		); err != nil {
			return WebhookResult{}, fmt.Errorf("insert payment failed history: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return WebhookResult{}, fmt.Errorf("commit webhook tx: %w", err)
	}

	if payload.Type == EventPaymentSucceeded && s.statusPublisher != nil {
		pubCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := s.statusPublisher.PublishStatusEvent(pubCtx, orderID, "ACCEPTED", riderID, updatedAt); err != nil {
			slog.Warn("failed to publish ACCEPTED tracking event", "order_id", orderID, "error", err)
		}
		cancel()
	}

	resultStatus := "processed"
	if payload.Type == EventPaymentFailed {
		resultStatus = "payment_failed_recorded"
	}
	return WebhookResult{
		Status:  resultStatus,
		EventID: payload.ID,
		OrderID: orderID,
	}, nil
}
