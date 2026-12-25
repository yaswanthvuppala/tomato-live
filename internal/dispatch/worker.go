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

// WorkerConfig tunes dispatch search radii, offer expiry, retry backoff, reaper cadence, and batching.
type WorkerConfig struct {
	RadiiKm          []float64
	OfferTTL         time.Duration
	RetryBackoff     time.Duration
	PopTimeout       time.Duration
	ReaperInterval   time.Duration
	ReaperBatchLimit int
	Batch            BatchConfig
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
		Batch:            DefaultBatchConfig(),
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
	if cfg.Batch.MaxPickupKm <= 0 {
		cfg.Batch = def.Batch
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

// DispatchOnce runs a single surge- and batch-aware match-and-offer attempt for orderID.
func (w *Worker) DispatchOnce(ctx context.Context, orderID string) error {
	var status string
	var riderID *string
	var restLat, restLng, delLat, delLng float64
	err := w.pool.QueryRow(ctx, `
		SELECT o.status, o.rider_id, rest.lat, rest.lng, o.delivery_lat, o.delivery_lng
		FROM orders o
		JOIN restaurants rest ON rest.id = o.restaurant_id
		WHERE o.id = $1`,
		orderID,
	).Scan(&status, &riderID, &restLat, &restLng, &delLat, &delLng)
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

	surge, err := ComputeZoneSurge(ctx, w.pool, w.locations, restLat, restLng, w.cfg.RadiiKm[0], w.cfg.RetryBackoff)
	if err != nil {
		slog.Warn("zone surge lookup failed, using baseline", "order_id", orderID, "error", err)
		surge = ComputeSurge(1, 1, w.cfg.RetryBackoff)
	}

	candidateStop := RouteStop{
		OrderID:     orderID,
		Status:      status,
		RestLat:     restLat,
		RestLng:     restLng,
		DeliveryLat: delLat,
		DeliveryLng: delLng,
	}

	chosen, err := w.findBestEligibleRider(ctx, candidateStop, excludeIDs, surge)
	if err != nil {
		return err
	}
	if chosen.riderID == "" {
		slog.Info("no eligible rider available, scheduling retry",
			"order_id", orderID, "backoff", surge.EffectiveRetryBackoff, "surge_multiplier", surge.Multiplier)
		return w.queue.ScheduleRetry(ctx, orderID, surge.EffectiveRetryBackoff)
	}

	return w.createOffer(ctx, orderID, chosen.riderID, surge.Multiplier, chosen.detourKm)
}

type riderCandidate struct {
	riderID  string
	score    float64
	detourKm *float64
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

func (w *Worker) loadActiveAssignedOrders(ctx context.Context, riderIDs []string) (map[string]RouteStop, error) {
	result := make(map[string]RouteStop, len(riderIDs))
	if len(riderIDs) == 0 {
		return result, nil
	}
	rows, err := w.pool.Query(ctx, `
		SELECT o.rider_id, o.id, o.status, rest.lat, rest.lng, o.delivery_lat, o.delivery_lng
		FROM orders o
		JOIN restaurants rest ON rest.id = o.restaurant_id
		WHERE o.rider_id = ANY($1::uuid[]) AND o.status IN ('ASSIGNED', 'PICKED_UP')
		ORDER BY o.assigned_at ASC NULLS LAST`,
		riderIDs,
	)
	if err != nil {
		return nil, fmt.Errorf("load active orders for batching: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var rid string
		var stop RouteStop
		if err := rows.Scan(&rid, &stop.OrderID, &stop.Status, &stop.RestLat, &stop.RestLng, &stop.DeliveryLat, &stop.DeliveryLng); err != nil {
			return nil, fmt.Errorf("scan active order for batching: %w", err)
		}
		if _, exists := result[rid]; !exists {
			result[rid] = stop
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate active orders for batching: %w", err)
	}
	return result, nil
}

func (w *Worker) searchRadiiForSurge(startRadius float64) []float64 {
	if startRadius <= 0 {
		return w.cfg.RadiiKm
	}
	radii := make([]float64, 0, len(w.cfg.RadiiKm)+1)
	seen := make(map[float64]bool, len(w.cfg.RadiiKm)+1)
	for _, r := range w.cfg.RadiiKm {
		if r < startRadius {
			continue
		}
		if !seen[r] {
			seen[r] = true
			radii = append(radii, r)
		}
	}
	if len(radii) == 0 {
		return w.cfg.RadiiKm
	}
	return radii
}

func (w *Worker) findBestEligibleRider(ctx context.Context, candidate RouteStop, excludeIDs []string, surge SurgeSnapshot) (riderCandidate, error) {
	radii := w.searchRadiiForSurge(surge.EffectiveStartRadiusKm)

	for _, radiusKm := range radii {
		nearby, err := w.locations.NearbyAvailable(ctx, candidate.RestLat, candidate.RestLng, radiusKm, excludeIDs)
		if err != nil {
			return riderCandidate{}, fmt.Errorf("nearby search (radius=%.1fkm): %w", radiusKm, err)
		}
		if len(nearby) == 0 {
			continue
		}

		ids := make([]string, len(nearby))
		for i, nr := range nearby {
			ids[i] = nr.RiderID
		}

		type riderLoad struct {
			activeOrders int
			capacity     int
		}
		// Cross-check authoritative durable state in PostgreSQL.
		rows, err := w.pool.Query(ctx, `
			SELECT id, active_orders, capacity
			FROM riders
			WHERE id = ANY($1::uuid[]) AND status = 'AVAILABLE' AND active_orders < capacity`,
			ids,
		)
		if err != nil {
			return riderCandidate{}, fmt.Errorf("cross-check eligible riders: %w", err)
		}
		eligible := make(map[string]riderLoad, len(ids))
		var partiallyLoaded []string
		for rows.Next() {
			var id string
			var load riderLoad
			if err := rows.Scan(&id, &load.activeOrders, &load.capacity); err != nil {
				rows.Close()
				return riderCandidate{}, fmt.Errorf("scan eligible rider: %w", err)
			}
			eligible[id] = load
			if load.activeOrders == 1 && w.cfg.Batch.Enabled {
				partiallyLoaded = append(partiallyLoaded, id)
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return riderCandidate{}, fmt.Errorf("iterate eligible riders: %w", err)
		}
		if len(eligible) == 0 {
			continue
		}

		activeOrdersMap := map[string]RouteStop{}
		if len(partiallyLoaded) > 0 {
			activeOrdersMap, err = w.loadActiveAssignedOrders(ctx, partiallyLoaded)
			if err != nil {
				return riderCandidate{}, err
			}
		}

		var best riderCandidate
		found := false
		for _, nr := range nearby {
			load, ok := eligible[nr.RiderID]
			if !ok {
				continue
			}

			var detourPtr *float64
			if load.activeOrders > 0 {
				// Route-aware 2-order batching only evaluates riders with 1 active ASSIGNED order.
				if load.activeOrders >= 2 || !w.cfg.Batch.Enabled {
					continue
				}
				activeStop, hasStop := activeOrdersMap[nr.RiderID]
				if !hasStop {
					continue
				}
				eval, compatible := EvaluateBatch(nr.Lat, nr.Lng, activeStop, candidate, w.cfg.Batch)
				if !compatible {
					continue
				}
				d := eval.DetourKm
				detourPtr = &d
			}

			score := ScoreCandidate(nr.DistanceKm, load.activeOrders, surge.Multiplier, detourPtr, w.cfg.Batch.BonusKm)
			if !found || score < best.score {
				best = riderCandidate{
					riderID:  nr.RiderID,
					score:    score,
					detourKm: detourPtr,
				}
				found = true
			}
		}
		if found {
			return best, nil
		}
	}
	return riderCandidate{}, nil
}

func (w *Worker) createOffer(ctx context.Context, orderID, riderID string, surgeMultiplier float64, detourKm *float64) error {
	if surgeMultiplier < 1.0 {
		surgeMultiplier = 1.0
	}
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
		INSERT INTO dispatch_offers (order_id, rider_id, attempt_number, status, offered_at, expires_at, surge_multiplier, detour_km)
		VALUES ($1, $2, $3, 'PENDING', NOW(), NOW() + ($4 * INTERVAL '1 second'), $5, $6)
		RETURNING id`,
		orderID, riderID, nextAttempt, ttlSeconds, surgeMultiplier, detourKm,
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
	slog.Info("dispatch offer created",
		"offer_id", offerID, "order_id", orderID, "rider_id", riderID,
		"attempt", nextAttempt, "surge_multiplier", surgeMultiplier, "detour_km", detourKm)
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
