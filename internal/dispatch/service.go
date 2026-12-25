package dispatch

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"tomato-live/internal/auth"
	"tomato-live/internal/riders"
)

var (
	ErrNotFound              = errors.New("not found")
	ErrForbidden             = errors.New("forbidden")
	ErrRiderUnavailableFull  = errors.New("rider is unavailable or at capacity")
	ErrOfferExpiredOrClaimed = errors.New("offer expired or already claimed")
	ErrOrderAlreadyAssigned  = errors.New("order already assigned or no longer ready")
)

// OfferView matches the locked GET /api/riders/{id}/offers contract ("offer_id", "order_id")
// with backwards-compatible pickup/drop metadata.
type OfferView struct {
	OfferID         string    `json:"offer_id"`
	OrderID         string    `json:"order_id"`
	AttemptNumber   int       `json:"attempt_number"`
	ExpiresAt       time.Time `json:"expires_at"`
	PickupLat       float64   `json:"pickup_lat"`
	PickupLng       float64   `json:"pickup_lng"`
	DeliveryLat     float64   `json:"delivery_lat"`
	DeliveryLng     float64   `json:"delivery_lng"`
	DeliveryAddress string    `json:"delivery_address"`
	RestaurantName  string    `json:"restaurant_name"`
	SurgeMultiplier float64   `json:"surge_multiplier,omitempty"`
	DetourKm        *float64  `json:"detour_km,omitempty"`
}

// AcceptResult is returned on a successful atomic offer acceptance.
type AcceptResult struct {
	OfferID      string  `json:"offer_id"`
	OrderID      string  `json:"order_id"`
	RiderID      string  `json:"rider_id"`
	OrderStatus  string  `json:"order_status"`
	ActiveOrders int     `json:"active_orders"`
	RiderStatus  string  `json:"rider_status"`
	BatchID      *string `json:"batch_id,omitempty"`
}

// StatusEventPublisher broadcasts order assignment transitions to M5 live tracking.
type StatusEventPublisher interface {
	PublishStatusEvent(ctx context.Context, orderID, status string, riderID *string, updatedAt time.Time) error
}

// Service implements rider-facing offer listing, rejection, and atomic acceptance.
type Service struct {
	pool      *pgxpool.Pool
	locations riders.LocationStore
	queue     Enqueuer
	statusPub StatusEventPublisher
}

// NewService constructs a dispatch Service.
func NewService(pool *pgxpool.Pool, locations riders.LocationStore, queue Enqueuer) *Service {
	return &Service{
		pool:      pool,
		locations: locations,
		queue:     queue,
	}
}

// SetStatusEventPublisher attaches the M5 status publisher called after offer acceptance commits.
func (s *Service) SetStatusEventPublisher(pub StatusEventPublisher) {
	s.statusPub = pub
}

// ListRiderOffers returns active PENDING, unexpired offers for riderID joined with pickup/drop coords.
func (s *Service) ListRiderOffers(ctx context.Context, actorID, role, riderID string) ([]OfferView, error) {
	var ownerUserID string
	err := s.pool.QueryRow(ctx, `SELECT user_id FROM riders WHERE id = $1`, riderID).Scan(&ownerUserID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("%w: rider not found", ErrNotFound)
		}
		return nil, fmt.Errorf("query rider owner: %w", err)
	}
	if role != auth.RoleAdmin && ownerUserID != actorID {
		return nil, fmt.Errorf("%w: rider does not belong to caller", ErrForbidden)
	}

	rows, err := s.pool.Query(ctx, `
		SELECT d.id, d.order_id, d.attempt_number, d.expires_at,
		       rest.lat, rest.lng, o.delivery_lat, o.delivery_lng, o.delivery_address, rest.name,
		       d.surge_multiplier, d.detour_km
		FROM dispatch_offers d
		JOIN orders o ON o.id = d.order_id
		JOIN restaurants rest ON rest.id = o.restaurant_id
		WHERE d.rider_id = $1 AND d.status = 'PENDING' AND d.expires_at > NOW()
		ORDER BY d.offered_at DESC`,
		riderID,
	)
	if err != nil {
		return nil, fmt.Errorf("list rider offers: %w", err)
	}
	defer rows.Close()

	offers := make([]OfferView, 0)
	for rows.Next() {
		var ov OfferView
		if err := rows.Scan(
			&ov.OfferID, &ov.OrderID, &ov.AttemptNumber, &ov.ExpiresAt,
			&ov.PickupLat, &ov.PickupLng, &ov.DeliveryLat, &ov.DeliveryLng,
			&ov.DeliveryAddress, &ov.RestaurantName,
			&ov.SurgeMultiplier, &ov.DetourKm,
		); err != nil {
			return nil, fmt.Errorf("scan rider offer: %w", err)
		}
		offers = append(offers, ov)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate rider offers: %w", err)
	}
	return offers, nil
}

// RejectOffer marks an unexpired PENDING offer REJECTED (only if owned by caller) and re-queues the order.
func (s *Service) RejectOffer(ctx context.Context, actorID, riderID, offerID string) (string, error) {
	var ownerUserID string
	err := s.pool.QueryRow(ctx, `SELECT user_id FROM riders WHERE id = $1`, riderID).Scan(&ownerUserID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", fmt.Errorf("%w: rider not found", ErrNotFound)
		}
		return "", fmt.Errorf("query rider owner: %w", err)
	}
	if ownerUserID != actorID {
		return "", fmt.Errorf("%w: rider does not belong to caller", ErrForbidden)
	}

	var orderID string
	err = s.pool.QueryRow(ctx, `
		UPDATE dispatch_offers
		SET status = 'REJECTED', responded_at = NOW()
		WHERE id = $1 AND rider_id = $2 AND status = 'PENDING' AND expires_at > NOW()
		RETURNING order_id`,
		offerID, riderID,
	).Scan(&orderID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", ErrOfferExpiredOrClaimed
		}
		return "", fmt.Errorf("reject offer: %w", err)
	}

	if s.queue != nil {
		enqCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := s.queue.Enqueue(enqCtx, orderID); err != nil {
			slog.Error("failed to re-queue order after reject", "order_id", orderID, "error", err)
		}
	}
	return orderID, nil
}

// AcceptOffer executes the atomic 5-step assignment transaction in strict global lock order:
// riders -> dispatch_offers -> orders.
//
// Invariants enforced:
//   - I1 Zero double-assignment: conditional offer UPDATE + conditional order UPDATE + partial UNIQUE index.
//   - I2 Zero capacity overflow: rider row locked FOR UPDATE + active_orders < capacity check + DB CHECK backstop.
//   - I3 Strict idempotency: duplicate/late accepts yield 409 OFFER_EXPIRED_OR_CLAIMED with zero duplicate mutations.
func (s *Service) AcceptOffer(ctx context.Context, actorID, riderID, offerID string) (AcceptResult, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return AcceptResult{}, fmt.Errorf("begin accept offer tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Step 1: Lock rider row FIRST (lock order: riders -> dispatch_offers -> orders).
	var ownerUserID, riderStatus string
	var activeOrders, capacity int
	err = tx.QueryRow(ctx, `
		SELECT user_id, active_orders, capacity, status
		FROM riders
		WHERE id = $1
		FOR UPDATE`,
		riderID,
	).Scan(&ownerUserID, &activeOrders, &capacity, &riderStatus)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return AcceptResult{}, fmt.Errorf("%w: rider not found", ErrNotFound)
		}
		return AcceptResult{}, fmt.Errorf("lock rider row: %w", err)
	}
	if ownerUserID != actorID {
		return AcceptResult{}, fmt.Errorf("%w: rider does not belong to caller", ErrForbidden)
	}
	if riderStatus != riders.StatusAvailable || activeOrders >= capacity {
		return AcceptResult{}, ErrRiderUnavailableFull
	}

	// Step 2: Conditionally claim dispatch_offers (requires RowsAffected() == 1).
	var orderID string
	err = tx.QueryRow(ctx, `
		UPDATE dispatch_offers
		SET status = 'ACCEPTED', responded_at = NOW()
		WHERE id = $1 AND rider_id = $2 AND status = 'PENDING' AND expires_at > NOW()
		RETURNING order_id`,
		offerID, riderID,
	).Scan(&orderID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return AcceptResult{}, ErrOfferExpiredOrClaimed
		}
		return AcceptResult{}, fmt.Errorf("accept dispatch offer: %w", err)
	}

	// Step 3: Conditionally assign orders (requires RowsAffected() == 1).
	// Pair strictly into 2-order batches: only create a batch_id when the surviving active order
	// has not already belonged to a previous batch (prevents rolling chains across a rider's shift).
	var batchID *string
	if activeOrders == 1 {
		var existingOrderID string
		var existingBatchID *string
		err := tx.QueryRow(ctx, `
			SELECT id, batch_id
			FROM orders
			WHERE rider_id = $1 AND status IN ('ASSIGNED', 'PICKED_UP') AND id <> $2
			ORDER BY assigned_at ASC NULLS LAST
			LIMIT 1`,
			riderID, orderID,
		).Scan(&existingOrderID, &existingBatchID)
		if err == nil && (existingBatchID == nil || *existingBatchID == "") {
			bid := existingOrderID
			batchID = &bid
			if _, err := tx.Exec(ctx, `
				UPDATE orders
				SET batch_id = $1, updated_at = NOW()
				WHERE id = $2 AND batch_id IS NULL`,
				bid, existingOrderID,
			); err != nil {
				return AcceptResult{}, fmt.Errorf("set batch_id on existing order: %w", err)
			}
		} else if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return AcceptResult{}, fmt.Errorf("lookup active order for batching: %w", err)
		}
	}

	orderTag, err := tx.Exec(ctx, `
		UPDATE orders
		SET rider_id = $1, status = 'ASSIGNED', assigned_at = NOW(), batch_id = $3, updated_at = NOW()
		WHERE id = $2 AND status = 'READY' AND rider_id IS NULL`,
		riderID, orderID, batchID,
	)
	if err != nil {
		return AcceptResult{}, fmt.Errorf("assign order: %w", err)
	}
	if orderTag.RowsAffected() != 1 {
		return AcceptResult{}, ErrOrderAlreadyAssigned
	}

	// Step 4: Increment rider active_orders and flip to BUSY when capacity is reached.
	var newActive int
	var newRiderStatus string
	err = tx.QueryRow(ctx, `
		UPDATE riders
		SET active_orders = active_orders + 1,
		    status = CASE WHEN active_orders + 1 >= capacity THEN 'BUSY' ELSE status END,
		    updated_at = NOW()
		WHERE id = $1
		RETURNING active_orders, status`,
		riderID,
	).Scan(&newActive, &newRiderStatus)
	if err != nil {
		return AcceptResult{}, fmt.Errorf("increment rider active_orders: %w", err)
	}

	// Step 5: Append audit history row (READY -> ASSIGNED).
	if _, err := tx.Exec(ctx, `
		INSERT INTO order_status_history (order_id, from_status, to_status, actor_id, actor_role, reason)
		VALUES ($1, 'READY', 'ASSIGNED', $2, 'rider', 'offer accepted')`,
		orderID, actorID,
	); err != nil {
		return AcceptResult{}, fmt.Errorf("insert assign history: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return AcceptResult{}, fmt.Errorf("commit accept offer tx: %w", err)
	}

	// Best-effort Redis active-order tracking set update for M5 live fan-out.
	if s.locations != nil {
		trackCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := s.locations.AddActiveOrder(trackCtx, riderID, orderID); err != nil {
			slog.Warn("failed to update rider active_orders cache in redis", "rider_id", riderID, "order_id", orderID, "error", err)
		}
		cancel()
	}

	if s.statusPub != nil {
		pubCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		rid := riderID
		if err := s.statusPub.PublishStatusEvent(pubCtx, orderID, "ASSIGNED", &rid, time.Now().UTC()); err != nil {
			slog.Warn("failed to publish ASSIGNED tracking event", "order_id", orderID, "error", err)
		}
		cancel()
	}

	return AcceptResult{
		OfferID:      offerID,
		OrderID:      orderID,
		RiderID:      riderID,
		OrderStatus:  "ASSIGNED",
		ActiveOrders: newActive,
		RiderStatus:  newRiderStatus,
		BatchID:      batchID,
	}, nil
}

// GetZoneSurge returns the live supply/demand surge snapshot around (lat, lng) for admin ops visibility.
func (s *Service) GetZoneSurge(ctx context.Context, lat, lng, radiusKm float64) (SurgeSnapshot, error) {
	return ComputeZoneSurge(ctx, s.pool, s.locations, lat, lng, radiusKm, DefaultWorkerConfig().RetryBackoff)
}
