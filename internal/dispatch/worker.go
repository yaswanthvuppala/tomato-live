package dispatch

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"tomato-live/internal/riders"
)

const pgErrUniqueViolation = "23505"

// WorkerConfig tunes dispatch search radii, offer expiry, retry backoff, and reaper cadence.
type WorkerConfig struct {
	RadiiKm          []float64
	OfferTTL         time.Duration
	RetryBackoff     time.Duration
	PopTimeout       time.Duration
	ReaperInterval   time.Duration
	ReaperBatchLimit int
}

// DefaultWorkerConfig returns production defaults for single-city dispatch.
func DefaultWorkerConfig() WorkerConfig {
	return WorkerConfig{
		RadiiKm:          []float64{3, 7, 15},
		OfferTTL:         30 * time.Second,
		RetryBackoff:     5 * time.Second,
		PopTimeout:       2 * time.Second,
		ReaperInterval:   1 * time.Second,
		ReaperBatchLimit: 50,
	}
}

// Worker consumes dispatch:queue, matches nearest eligible riders, creates offers, and reaps expired offers.
type Worker struct {
	pool      *pgxpool.Pool
	locations riders.LocationStore
	queue     *RedisQueue
	cfg       WorkerConfig
}

// NewWorker builds a dispatch Worker with default values for any unset config fields.
func NewWorker(pool *pgxpool.Pool, locations riders.LocationStore, queue *RedisQueue, cfg WorkerConfig) *Worker {
	def := DefaultWorkerConfig()
	if len(cfg.RadiiKm) == 0 {
		cfg.RadiiKm = def.RadiiKm
	}
	if cfg.OfferTTL <= 0 {
		cfg.OfferTTL = def.OfferTTL
	}
	if cfg.RetryBackoff <= 0 {
		cfg.RetryBackoff = def.RetryBackoff
	}
	if cfg.PopTimeout <= 0 {
		cfg.PopTimeout = def.PopTimeout
	}
	if cfg.ReaperInterval <= 0 {
		cfg.ReaperInterval = def.ReaperInterval
	}
	if cfg.ReaperBatchLimit <= 0 {
		cfg.ReaperBatchLimit = def.ReaperBatchLimit
	}
	return &Worker{
		pool:      pool,
		locations: locations,
		queue:     queue,
		cfg:       cfg,
	}
}

// StartWorker runs the dispatch loop until ctx is cancelled.
// BRPOP uses a short timeout (2s) so shutdown completes promptly without hanging.
func (w *Worker) StartWorker(ctx context.Context) {
	slog.Info("dispatch worker started", "radii_km", w.cfg.RadiiKm, "offer_ttl", w.cfg.OfferTTL)
	defer slog.Info("dispatch worker stopped")

	for {
		if ctx.Err() != nil {
			return
		}

		if _, err := w.queue.PromoteDueRetries(ctx, time.Now(), int64(w.cfg.ReaperBatchLimit)); err != nil && ctx.Err() == nil {
			slog.Warn("dispatch retry promotion failed", "error", err)
		}

		orderID, ok, err := w.queue.Pop(ctx, w.cfg.PopTimeout)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			slog.Error("dispatch queue pop failed", "error", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(500 * time.Millisecond):
			}
			continue
		}
		if !ok {
			continue
		}

		if err := w.DispatchOnce(ctx, orderID); err != nil && ctx.Err() == nil {
			slog.Error("dispatch order failed", "order_id", orderID, "error", err)
			// Re-queue with backoff so transient DB/Redis blips do not silently drop a READY order.
			if retryErr := w.queue.ScheduleRetry(context.Background(), orderID, w.cfg.RetryBackoff); retryErr != nil {
				slog.Error("failed to schedule dispatch retry", "order_id", orderID, "error", retryErr)
			}
		}
	}
}

// DispatchOnce runs a single match-and-offer attempt for orderID.
func (w *Worker) DispatchOnce(ctx context.Context, orderID string) error {
	var status string
	var riderID *string
	var restLat, restLng float64
	err := w.pool.QueryRow(ctx, `
		SELECT o.status, o.rider_id, rest.lat, rest.lng
		FROM orders o
		JOIN restaurants rest ON rest.id = o.restaurant_id
		WHERE o.id = $1`,
		orderID,
	).Scan(&status, &riderID, &restLat, &restLng)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		return fmt.Errorf("load order for dispatch: %w", err)
	}
	if status != "READY" || riderID != nil {
		return nil // already assigned, cancelled, or not yet ready
	}

	var hasPending bool
	if err := w.pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM dispatch_offers
			WHERE order_id = $1 AND status = 'PENDING' AND expires_at > NOW()
		)`,
		orderID,
	).Scan(&hasPending); err != nil {
		return fmt.Errorf("check pending offer: %w", err)
	}
	if hasPending {
		return nil
	}

	excludeIDs, err := w.loadExcludedRiders(ctx, orderID)
	if err != nil {
		return err
	}

	chosenRiderID, err := w.findNearestEligibleRider(ctx, restLat, restLng, excludeIDs)
	if err != nil {
		return err
	}
	if chosenRiderID == "" {
		slog.Info("no eligible rider available, scheduling retry", "order_id", orderID, "backoff", w.cfg.RetryBackoff)
		return w.queue.ScheduleRetry(ctx, orderID, w.cfg.RetryBackoff)
	}

	return w.createOffer(ctx, orderID, chosenRiderID)
}

func (w *Worker) loadExcludedRiders(ctx context.Context, orderID string) ([]string, error) {
	rows, err := w.pool.Query(ctx, `
		SELECT DISTINCT rider_id
		FROM dispatch_offers
		WHERE order_id = $1 AND status IN ('REJECTED', 'EXPIRED')`,
		orderID,
	)
	if err != nil {
		return nil, fmt.Errorf("load excluded riders: %w", err)
	}
	defer rows.Close()

	var excluded []string
	for rows.Next() {
		var rid string
		if err := rows.Scan(&rid); err != nil {
			return nil, fmt.Errorf("scan excluded rider: %w", err)
		}
		excluded = append(excluded, rid)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate excluded riders: %w", err)
	}
	return excluded, nil
}

func (w *Worker) findNearestEligibleRider(ctx context.Context, lat, lng float64, excludeIDs []string) (string, error) {
	for _, radiusKm := range w.cfg.RadiiKm {
		nearby, err := w.locations.NearbyAvailable(ctx, lat, lng, radiusKm, excludeIDs)
		if err != nil {
			return "", fmt.Errorf("nearby search (radius=%.1fkm): %w", radiusKm, err)
		}
		if len(nearby) == 0 {
			continue
		}

		ids := make([]string, len(nearby))
		for i, nr := range nearby {
			ids[i] = nr.RiderID
		}

		// Cross-check authoritative durable state in PostgreSQL.
		rows, err := w.pool.Query(ctx, `
			SELECT id
			FROM riders
			WHERE id = ANY($1::uuid[]) AND status = 'AVAILABLE' AND active_orders < capacity`,
			ids,
		)
		if err != nil {
			return "", fmt.Errorf("cross-check eligible riders: %w", err)
		}
		eligible := make(map[string]bool, len(ids))
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return "", fmt.Errorf("scan eligible rider: %w", err)
			}
			eligible[id] = true
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return "", fmt.Errorf("iterate eligible riders: %w", err)
		}

		// Preserve Redis GEOSEARCH ascending distance ordering.
		for _, nr := range nearby {
			if eligible[nr.RiderID] {
				return nr.RiderID, nil
			}
		}
	}
	return "", nil
}

func (w *Worker) createOffer(ctx context.Context, orderID, riderID string) error {
	tx, err := w.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin create offer tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var status string
	var assignedRider *string
	err = tx.QueryRow(ctx, `SELECT status, rider_id FROM orders WHERE id = $1`, orderID).Scan(&status, &assignedRider)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		return fmt.Errorf("re-check order before offer: %w", err)
	}
	if status != "READY" || assignedRider != nil {
		return nil
	}

	var nextAttempt int
	if err := tx.QueryRow(ctx, `
		SELECT COALESCE(MAX(attempt_number), 0) + 1
		FROM dispatch_offers
		WHERE order_id = $1`,
		orderID,
	).Scan(&nextAttempt); err != nil {
		return fmt.Errorf("compute attempt_number: %w", err)
	}

	// Compute expires_at using Postgres's NOW() so offer creation, expiry, and accept share one clock.
	ttlSeconds := w.cfg.OfferTTL.Seconds()
	var offerID string
	err = tx.QueryRow(ctx, `
		INSERT INTO dispatch_offers (order_id, rider_id, attempt_number, status, offered_at, expires_at)
		VALUES ($1, $2, $3, 'PENDING', NOW(), NOW() + ($4 * INTERVAL '1 second'))
		RETURNING id`,
		orderID, riderID, nextAttempt, ttlSeconds,
	).Scan(&offerID)
	if err != nil {
		if isUniqueViolation(err) {
			// Another worker concurrently created a PENDING offer or took this attempt_number; skip cleanly.
			return nil
		}
		return fmt.Errorf("insert dispatch offer: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit create offer tx: %w", err)
	}
	slog.Info("dispatch offer created", "offer_id", offerID, "order_id", orderID, "rider_id", riderID, "attempt", nextAttempt)
	return nil
}

// StartReaper runs the expired-offer reaper ticker until ctx is cancelled.
func (w *Worker) StartReaper(ctx context.Context) {
	slog.Info("dispatch expiry reaper started", "interval", w.cfg.ReaperInterval)
	defer slog.Info("dispatch expiry reaper stopped")

	ticker := time.NewTicker(w.cfg.ReaperInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := w.ReapExpiredOnce(ctx); err != nil && ctx.Err() == nil {
				slog.Error("dispatch reaper sweep failed", "error", err)
			}
		}
	}
}

// ReapExpiredOnce atomically expires up to ReaperBatchLimit overdue PENDING offers using
// FOR UPDATE SKIP LOCKED (avoiding blocking against concurrent accept transactions), commits,
// and re-queues affected order IDs onto dispatch:queue.
func (w *Worker) ReapExpiredOnce(ctx context.Context) (int, error) {
	tx, err := w.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin reaper tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	rows, err := tx.Query(ctx, `
		SELECT id, order_id
		FROM dispatch_offers
		WHERE status = 'PENDING' AND expires_at <= NOW()
		ORDER BY expires_at ASC
		FOR UPDATE SKIP LOCKED
		LIMIT $1`,
		w.cfg.ReaperBatchLimit,
	)
	if err != nil {
		return 0, fmt.Errorf("select expired offers: %w", err)
	}

	var offerIDs []string
	var orderIDs []string
	seenOrders := make(map[string]struct{})
	for rows.Next() {
		var offerID, orderID string
		if err := rows.Scan(&offerID, &orderID); err != nil {
			rows.Close()
			return 0, fmt.Errorf("scan expired offer: %w", err)
		}
		offerIDs = append(offerIDs, offerID)
		if _, dup := seenOrders[orderID]; !dup {
			seenOrders[orderID] = struct{}{}
			orderIDs = append(orderIDs, orderID)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("iterate expired offers: %w", err)
	}
	if len(offerIDs) == 0 {
		return 0, nil
	}

	if _, err := tx.Exec(ctx, `
		UPDATE dispatch_offers
		SET status = 'EXPIRED', responded_at = NOW()
		WHERE id = ANY($1::uuid[]) AND status = 'PENDING'`,
		offerIDs,
	); err != nil {
		return 0, fmt.Errorf("expire offers: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit reaper tx: %w", err)
	}

	enqueueCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for _, orderID := range orderIDs {
		if err := w.queue.Enqueue(enqueueCtx, orderID); err != nil {
			slog.Error("reaper failed to re-queue order", "order_id", orderID, "error", err)
		}
	}

	slog.Info("reaped expired offers", "count", len(offerIDs), "requeued_orders", len(orderIDs))
	return len(offerIDs), nil
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == pgErrUniqueViolation
}
