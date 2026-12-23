package tracking

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"tomato-live/internal/auth"
	"tomato-live/internal/riders"
)

const activeOrdersWarmTTL = 30 * time.Second

var (
	ErrNotFound  = errors.New("order not found")
	ErrForbidden = errors.New("forbidden")
)

// Channel returns the Redis Pub/Sub channel name for live order tracking updates.
func Channel(orderID string) string {
	return "order:track:" + orderID
}

// ActiveOrdersWarmKey marks that Redis has already checked Postgres for a rider's active orders,
// preventing idle riders (0 active orders) from hitting Postgres on every 5s GPS ping.
func ActiveOrdersWarmKey(riderID string) string {
	return "rider:active_orders_warm:" + riderID
}

// TrackingEvent is the JSON payload published on order:track:<order_id> and streamed via SSE.
type TrackingEvent struct {
	OrderID    string    `json:"order_id"`
	RiderID    string    `json:"rider_id,omitempty"`
	Status     string    `json:"status"`
	Lat        *float64  `json:"lat,omitempty"`
	Lng        *float64  `json:"lng,omitempty"`
	DistanceKm *float64  `json:"distance_km,omitempty"`
	ETASeconds *int      `json:"eta_seconds,omitempty"`
	UpdatedAt  time.Time `json:"updated_at"`
}

// Service implements M5 live tracking fan-out over Redis Pub/Sub, snapshots, and Haversine ETA.
type Service struct {
	pool        *pgxpool.Pool
	rdb         *redis.Client
	avgSpeedKmh float64
}

// NewService constructs a tracking Service using PostgreSQL, Redis Pub/Sub, and configured city speed.
func NewService(pool *pgxpool.Pool, rdb *redis.Client, avgSpeedKmh float64) *Service {
	if avgSpeedKmh <= 0 {
		avgSpeedKmh = DefaultAvgSpeedKmh
	}
	return &Service{
		pool:        pool,
		rdb:         rdb,
		avgSpeedKmh: avgSpeedKmh,
	}
}

// PublishRiderLocation computes distance & ETA for every active ASSIGNED/PICKED_UP order carried by riderID
// and PUBLISHes an update event onto order:track:<order_id>.
func (s *Service) PublishRiderLocation(ctx context.Context, riderID string, lat, lng float64, updatedAt time.Time) error {
	if s.rdb == nil || s.pool == nil {
		return nil
	}

	orderIDs, err := s.activeOrdersForRider(ctx, riderID)
	if err != nil {
		return err
	}
	if len(orderIDs) == 0 {
		return nil
	}

	var firstErr error
	for _, orderID := range orderIDs {
		var status string
		var restLat, restLng, delivLat, delivLng float64
		err := s.pool.QueryRow(ctx, `
			SELECT o.status, rest.lat, rest.lng, o.delivery_lat, o.delivery_lng
			FROM orders o
			JOIN restaurants rest ON rest.id = o.restaurant_id
			WHERE o.id = $1 AND o.rider_id = $2`,
			orderID, riderID,
		).Scan(&status, &restLat, &restLng, &delivLat, &delivLng)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				// Clean stale Redis cache entry if order is no longer assigned to this rider.
				_ = s.rdb.SRem(ctx, riders.ActiveOrdersKey(riderID), orderID).Err()
				continue
			}
			if firstErr == nil {
				firstErr = fmt.Errorf("load order routing coords (%s): %w", orderID, err)
			}
			continue
		}

		if status != "ASSIGNED" && status != "PICKED_UP" {
			_ = s.rdb.SRem(ctx, riders.ActiveOrdersKey(riderID), orderID).Err()
			continue
		}

		distKm, etaSec := s.computeWaypointETA(status, lat, lng, restLat, restLng, delivLat, delivLng)
		latCopy, lngCopy := lat, lng
		ev := TrackingEvent{
			OrderID:    orderID,
			RiderID:    riderID,
			Status:     status,
			Lat:        &latCopy,
			Lng:        &lngCopy,
			DistanceKm: &distKm,
			ETASeconds: &etaSec,
			UpdatedAt:  updatedAt.UTC(),
		}
		if err := s.publish(ctx, orderID, ev); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// PublishStatusEvent broadcasts an order lifecycle transition to order:track:<order_id>.
// For ASSIGNED and PICKED_UP, it enriches the event with the rider's latest cached position and ETA when available.
func (s *Service) PublishStatusEvent(ctx context.Context, orderID, status string, riderID *string, updatedAt time.Time) error {
	if s.rdb == nil {
		return nil
	}

	ev := TrackingEvent{
		OrderID:   orderID,
		Status:    status,
		UpdatedAt: updatedAt.UTC(),
	}
	if riderID != nil && *riderID != "" {
		ev.RiderID = *riderID
		if (status == "ASSIGNED" || status == "PICKED_UP") && s.pool != nil {
			var restLat, restLng, delivLat, delivLng float64
			var lastLat, lastLng *float64
			err := s.pool.QueryRow(ctx, `
				SELECT rest.lat, rest.lng, o.delivery_lat, o.delivery_lng, rd.last_lat, rd.last_lng
				FROM orders o
				JOIN restaurants rest ON rest.id = o.restaurant_id
				LEFT JOIN riders rd ON rd.id = o.rider_id
				WHERE o.id = $1`,
				orderID,
			).Scan(&restLat, &restLng, &delivLat, &delivLng, &lastLat, &lastLng)
			if err == nil {
				if posLat, posLng, ok := s.loadLatestRiderPos(ctx, *riderID, lastLat, lastLng); ok {
					distKm, etaSec := s.computeWaypointETA(status, posLat, posLng, restLat, restLng, delivLat, delivLng)
					ev.Lat = &posLat
					ev.Lng = &posLng
					ev.DistanceKm = &distKm
					ev.ETASeconds = &etaSec
				}
			}
		}
	}

	return s.publish(ctx, orderID, ev)
}

// Subscribe creates an active Redis Pub/Sub subscription for order:track:<order_id>.
// Waiting on Receive(ctx) ensures the subscription is registered before reading the initial snapshot.
func (s *Service) Subscribe(ctx context.Context, orderID string) (*redis.PubSub, error) {
	if s.rdb == nil {
		return nil, errors.New("redis client not configured")
	}
	pubsub := s.rdb.Subscribe(ctx, Channel(orderID))
	if _, err := pubsub.Receive(ctx); err != nil {
		_ = pubsub.Close()
		return nil, fmt.Errorf("subscribe %s: %w", Channel(orderID), err)
	}
	return pubsub, nil
}

// AuthorizeAndSnapshot verifies requester access and builds the initial SSE snapshot event
// using Redis HGETALL rider:pos:<rider_id> (falling back to Postgres riders.last_lat/last_lng).
func (s *Service) AuthorizeAndSnapshot(ctx context.Context, actorID, role, orderID string) (TrackingEvent, error) {
	var customerID, restOwnerID, status string
	var restLat, restLng, delivLat, delivLng float64
	var riderID, riderUserID *string
	var lastLat, lastLng *float64
	var updatedAt time.Time

	err := s.pool.QueryRow(ctx, `
		SELECT o.customer_id, rest.owner_id, o.rider_id, rd.user_id,
		       o.status, rest.lat, rest.lng, o.delivery_lat, o.delivery_lng,
		       rd.last_lat, rd.last_lng, o.updated_at
		FROM orders o
		JOIN restaurants rest ON rest.id = o.restaurant_id
		LEFT JOIN riders rd ON rd.id = o.rider_id
		WHERE o.id = $1`,
		orderID,
	).Scan(
		&customerID, &restOwnerID, &riderID, &riderUserID,
		&status, &restLat, &restLng, &delivLat, &delivLng,
		&lastLat, &lastLng, &updatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return TrackingEvent{}, ErrNotFound
		}
		return TrackingEvent{}, fmt.Errorf("load order tracking snapshot: %w", err)
	}

	if !canTrackOrder(actorID, role, customerID, restOwnerID, riderUserID) {
		return TrackingEvent{}, fmt.Errorf("%w: you do not have access to track this order", ErrForbidden)
	}

	ev := TrackingEvent{
		OrderID:   orderID,
		Status:    status,
		UpdatedAt: updatedAt.UTC(),
	}
	if riderID != nil && *riderID != "" {
		ev.RiderID = *riderID
		if posLat, posLng, ok := s.loadLatestRiderPos(ctx, *riderID, lastLat, lastLng); ok {
			ev.Lat = &posLat
			ev.Lng = &posLng
			if status == "ASSIGNED" || status == "PICKED_UP" {
				distKm, etaSec := s.computeWaypointETA(status, posLat, posLng, restLat, restLng, delivLat, delivLng)
				ev.DistanceKm = &distKm
				ev.ETASeconds = &etaSec
			}
		}
	}

	return ev, nil
}

func (s *Service) activeOrdersForRider(ctx context.Context, riderID string) ([]string, error) {
	ids, err := s.rdb.SMembers(ctx, riders.ActiveOrdersKey(riderID)).Result()
	if err != nil {
		slog.Warn("redis smembers active_orders failed, falling back to postgres", "rider_id", riderID, "error", err)
	} else if len(ids) > 0 {
		return ids, nil
	} else {
		// Avoid querying Postgres on every 5s ping for idle riders once recently checked.
		warm, warmErr := s.rdb.Exists(ctx, ActiveOrdersWarmKey(riderID)).Result()
		if warmErr == nil && warm > 0 {
			return nil, nil
		}
	}

	rows, err := s.pool.Query(ctx, `
		SELECT id
		FROM orders
		WHERE rider_id = $1 AND status IN ('ASSIGNED', 'PICKED_UP')`,
		riderID,
	)
	if err != nil {
		return nil, fmt.Errorf("fallback query active orders for rider: %w", err)
	}
	defer rows.Close()

	var dbIDs []string
	for rows.Next() {
		var oid string
		if err := rows.Scan(&oid); err != nil {
			return nil, fmt.Errorf("scan active order id: %w", err)
		}
		dbIDs = append(dbIDs, oid)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate active orders: %w", err)
	}

	pipe := s.rdb.Pipeline()
	if len(dbIDs) > 0 {
		members := make([]any, len(dbIDs))
		for i, id := range dbIDs {
			members[i] = id
		}
		pipe.SAdd(ctx, riders.ActiveOrdersKey(riderID), members...)
	}
	pipe.Set(ctx, ActiveOrdersWarmKey(riderID), "1", activeOrdersWarmTTL)
	if _, err := pipe.Exec(ctx); err != nil {
		slog.Warn("failed to backfill active_orders cache in redis", "rider_id", riderID, "error", err)
	}
	return dbIDs, nil
}

func (s *Service) loadLatestRiderPos(ctx context.Context, riderID string, fallbackLat, fallbackLng *float64) (float64, float64, bool) {
	if s.rdb != nil {
		vals, err := s.rdb.HGetAll(ctx, riders.PosKey(riderID)).Result()
		if err == nil && len(vals) > 0 {
			lat, latErr := strconv.ParseFloat(vals["lat"], 64)
			lng, lngErr := strconv.ParseFloat(vals["lng"], 64)
			if latErr == nil && lngErr == nil {
				return lat, lng, true
			}
		}
	}
	if fallbackLat != nil && fallbackLng != nil {
		return *fallbackLat, *fallbackLng, true
	}
	return 0, 0, false
}

func (s *Service) computeWaypointETA(status string, riderLat, riderLng, restLat, restLng, delivLat, delivLng float64) (float64, int) {
	targetLat, targetLng := delivLat, delivLng
	if status == "ASSIGNED" {
		targetLat, targetLng = restLat, restLng
	}
	distKm := round3(HaversineDistanceKm(riderLat, riderLng, targetLat, targetLng))
	etaSec := ComputeETASeconds(distKm, s.avgSpeedKmh)
	return distKm, etaSec
}

func (s *Service) publish(ctx context.Context, orderID string, ev TrackingEvent) error {
	payload, err := json.Marshal(ev)
	if err != nil {
		return fmt.Errorf("marshal tracking event: %w", err)
	}
	if err := s.rdb.Publish(ctx, Channel(orderID), payload).Err(); err != nil {
		return fmt.Errorf("redis publish %s: %w", Channel(orderID), err)
	}
	return nil
}

func canTrackOrder(actorID, role, customerID, restOwnerID string, riderUserID *string) bool {
	switch role {
	case auth.RoleAdmin:
		return true
	case auth.RoleCustomer:
		return customerID == actorID
	case auth.RoleRestaurant:
		return restOwnerID == actorID
	case auth.RoleRider:
		return riderUserID != nil && *riderUserID == actorID
	default:
		return false
	}
}
