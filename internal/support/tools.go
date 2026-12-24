package support

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"

	"tomato-live/internal/auth"
	"tomato-live/internal/riders"
	"tomato-live/internal/tracking"
)

const (
	ToolGetOrderStatus       = "get_order_status"
	ToolGetDispatchTimeline  = "get_dispatch_timeline"
	ToolGetRiderLiveLocation = "get_rider_live_location"
)

// Requester carries the authenticated caller's user_id and role for tool-level RBAC.
type Requester struct {
	UserID string
	Role   string
}

// OrderStatusToolOutput is the read-only payload returned by get_order_status.
type OrderStatusToolOutput struct {
	OrderID         string     `json:"order_id"`
	Status          string     `json:"status"`
	PaymentStatus   string     `json:"payment_status"`
	TotalPaise      int64      `json:"total_paise"`
	DeliveryAddress string     `json:"delivery_address"`
	RiderID         *string    `json:"rider_id,omitempty"`
	CreatedAt       time.Time  `json:"created_at"`
	PlacedAt        *time.Time `json:"placed_at,omitempty"`
	AcceptedAt      *time.Time `json:"accepted_at,omitempty"`
	ReadyAt         *time.Time `json:"ready_at,omitempty"`
	AssignedAt      *time.Time `json:"assigned_at,omitempty"`
	PickedUpAt      *time.Time `json:"picked_up_at,omitempty"`
	DeliveredAt     *time.Time `json:"delivered_at,omitempty"`
	CancelledAt     *time.Time `json:"cancelled_at,omitempty"`
	UpdatedAt       time.Time  `json:"updated_at"`
}

// DispatchTimelineToolOutput is the read-only payload returned by get_dispatch_timeline.
type DispatchTimelineToolOutput struct {
	OrderID       string              `json:"order_id"`
	History       []HistoryRecord     `json:"history"`
	Offers        []OfferRecord       `json:"offers"`
	DelayAnalysis DelayClassification `json:"delay_analysis"`
}

// RiderLocationToolOutput is the read-only payload returned by get_rider_live_location.
type RiderLocationToolOutput struct {
	OrderID    string   `json:"order_id"`
	Status     string   `json:"status"`
	Assigned   bool     `json:"assigned"`
	RiderID    *string  `json:"rider_id,omitempty"`
	Lat        *float64 `json:"lat,omitempty"`
	Lng        *float64 `json:"lng,omitempty"`
	Source     string   `json:"source"`
	DistanceKm *float64 `json:"distance_km,omitempty"`
	ETASeconds *int     `json:"eta_seconds,omitempty"`
	Note       string   `json:"note,omitempty"`
}

// ToolDefinition describes one read-only tool exposed to the LLM provider.
type ToolDefinition struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	Parameters  map[string]any `json:"parameters"`
}

// ToolDefinitions returns strictly read-only tool schemas (no mutating SQL is ever exposed).
func ToolDefinitions() []ToolDefinition {
	orderParam := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"order_id": map[string]any{
				"type":        "string",
				"description": "UUID of the order being queried",
			},
		},
		"required": []string{"order_id"},
	}
	return []ToolDefinition{
		{
			Name:        ToolGetOrderStatus,
			Description: "Read-only lookup of current order status, milestone timestamps, payment status, and total_paise.",
			Parameters:  orderParam,
		},
		{
			Name:        ToolGetDispatchTimeline,
			Description: "Read-only lookup of order status history, dispatch offer attempts, and deterministic delay classification.",
			Parameters:  orderParam,
		},
		{
			Name:        ToolGetRiderLiveLocation,
			Description: "Read-only lookup of the assigned rider's live Redis coordinates and Haversine ETA to the next waypoint.",
			Parameters:  orderParam,
		},
	}
}

func (s *Service) authorizeOrder(ctx context.Context, orderID string, req Requester) error {
	var customerID, restOwnerID string
	var riderUserID *string
	err := s.pool.QueryRow(ctx, `
		SELECT o.customer_id, rest.owner_id, rd.user_id
		FROM orders o
		JOIN restaurants rest ON rest.id = o.restaurant_id
		LEFT JOIN riders rd ON rd.id = o.rider_id
		WHERE o.id = $1`,
		orderID,
	).Scan(&customerID, &restOwnerID, &riderUserID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		return fmt.Errorf("authorize support order: %w", err)
	}

	switch req.Role {
	case auth.RoleAdmin:
		return nil
	case auth.RoleCustomer:
		if customerID == req.UserID {
			return nil
		}
	case auth.RoleRestaurant:
		if restOwnerID == req.UserID {
			return nil
		}
	case auth.RoleRider:
		if riderUserID != nil && *riderUserID == req.UserID {
			return nil
		}
	}
	return fmt.Errorf("%w: you do not have access to this order", ErrForbidden)
}

// GetOrderStatus executes the read-only get_order_status tool with ownership/RBAC enforcement.
func (s *Service) GetOrderStatus(ctx context.Context, orderID string, req Requester) (OrderStatusToolOutput, error) {
	if err := s.authorizeOrder(ctx, orderID, req); err != nil {
		return OrderStatusToolOutput{}, err
	}

	var out OrderStatusToolOutput
	err := s.pool.QueryRow(ctx, `
		SELECT o.id, o.status, COALESCE(p.status, 'UNKNOWN'), o.total_paise, o.delivery_address, o.rider_id,
		       o.created_at, o.placed_at, o.accepted_at, o.ready_at, o.assigned_at,
		       o.picked_up_at, o.delivered_at, o.cancelled_at, o.updated_at
		FROM orders o
		LEFT JOIN payments p ON p.order_id = o.id
		WHERE o.id = $1`,
		orderID,
	).Scan(
		&out.OrderID, &out.Status, &out.PaymentStatus, &out.TotalPaise, &out.DeliveryAddress, &out.RiderID,
		&out.CreatedAt, &out.PlacedAt, &out.AcceptedAt, &out.ReadyAt, &out.AssignedAt,
		&out.PickedUpAt, &out.DeliveredAt, &out.CancelledAt, &out.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return OrderStatusToolOutput{}, ErrNotFound
		}
		return OrderStatusToolOutput{}, fmt.Errorf("get_order_status query: %w", err)
	}
	return out, nil
}

// GetDispatchTimeline executes the read-only get_dispatch_timeline tool with ownership/RBAC enforcement.
func (s *Service) GetDispatchTimeline(ctx context.Context, orderID string, req Requester) (DispatchTimelineToolOutput, error) {
	if err := s.authorizeOrder(ctx, orderID, req); err != nil {
		return DispatchTimelineToolOutput{}, err
	}

	var snap OrderSnapshot
	err := s.pool.QueryRow(ctx, `
		SELECT id, status, created_at, placed_at, accepted_at, ready_at,
		       assigned_at, picked_up_at, delivered_at, cancelled_at
		FROM orders
		WHERE id = $1`,
		orderID,
	).Scan(
		&snap.ID, &snap.Status, &snap.CreatedAt, &snap.PlacedAt, &snap.AcceptedAt, &snap.ReadyAt,
		&snap.AssignedAt, &snap.PickedUpAt, &snap.DeliveredAt, &snap.CancelledAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return DispatchTimelineToolOutput{}, ErrNotFound
		}
		return DispatchTimelineToolOutput{}, fmt.Errorf("get_dispatch_timeline load order: %w", err)
	}

	hRows, err := s.pool.Query(ctx, `
		SELECT from_status, to_status, actor_role, reason, created_at
		FROM order_status_history
		WHERE order_id = $1
		ORDER BY created_at ASC, id ASC`,
		orderID,
	)
	if err != nil {
		return DispatchTimelineToolOutput{}, fmt.Errorf("get_dispatch_timeline load history: %w", err)
	}
	defer hRows.Close()

	history := make([]HistoryRecord, 0)
	for hRows.Next() {
		var h HistoryRecord
		if err := hRows.Scan(&h.FromStatus, &h.ToStatus, &h.ActorRole, &h.Reason, &h.CreatedAt); err != nil {
			return DispatchTimelineToolOutput{}, fmt.Errorf("scan history record: %w", err)
		}
		history = append(history, h)
	}
	if err := hRows.Err(); err != nil {
		return DispatchTimelineToolOutput{}, fmt.Errorf("iterate history records: %w", err)
	}

	oRows, err := s.pool.Query(ctx, `
		SELECT id, rider_id, attempt_number, status, offered_at, expires_at, responded_at
		FROM dispatch_offers
		WHERE order_id = $1
		ORDER BY attempt_number ASC`,
		orderID,
	)
	if err != nil {
		return DispatchTimelineToolOutput{}, fmt.Errorf("get_dispatch_timeline load offers: %w", err)
	}
	defer oRows.Close()

	offers := make([]OfferRecord, 0)
	for oRows.Next() {
		var o OfferRecord
		if err := oRows.Scan(&o.OfferID, &o.RiderID, &o.AttemptNumber, &o.Status, &o.OfferedAt, &o.ExpiresAt, &o.RespondedAt); err != nil {
			return DispatchTimelineToolOutput{}, fmt.Errorf("scan offer record: %w", err)
		}
		offers = append(offers, o)
	}
	if err := oRows.Err(); err != nil {
		return DispatchTimelineToolOutput{}, fmt.Errorf("iterate offer records: %w", err)
	}

	delay := ClassifyDelay(snap, history, offers, s.now().UTC(), s.thresholds)
	return DispatchTimelineToolOutput{
		OrderID:       orderID,
		History:       history,
		Offers:        offers,
		DelayAnalysis: delay,
	}, nil
}

// GetRiderLiveLocation executes the read-only get_rider_live_location tool using Redis rider:pos
// (with Postgres last_lat/last_lng fallback) and Haversine ETA.
func (s *Service) GetRiderLiveLocation(ctx context.Context, orderID string, req Requester) (RiderLocationToolOutput, error) {
	if err := s.authorizeOrder(ctx, orderID, req); err != nil {
		return RiderLocationToolOutput{}, err
	}

	var status string
	var restLat, restLng, delivLat, delivLng float64
	var riderID *string
	var lastLat, lastLng *float64
	err := s.pool.QueryRow(ctx, `
		SELECT o.status, o.rider_id, rest.lat, rest.lng, o.delivery_lat, o.delivery_lng,
		       rd.last_lat, rd.last_lng
		FROM orders o
		JOIN restaurants rest ON rest.id = o.restaurant_id
		LEFT JOIN riders rd ON rd.id = o.rider_id
		WHERE o.id = $1`,
		orderID,
	).Scan(&status, &riderID, &restLat, &restLng, &delivLat, &delivLng, &lastLat, &lastLng)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return RiderLocationToolOutput{}, ErrNotFound
		}
		return RiderLocationToolOutput{}, fmt.Errorf("get_rider_live_location query: %w", err)
	}

	out := RiderLocationToolOutput{
		OrderID:  orderID,
		Status:   status,
		Assigned: riderID != nil && *riderID != "",
		RiderID:  riderID,
		Source:   "none",
	}
	if !out.Assigned {
		out.Note = "no rider assigned yet"
		return out, nil
	}

	var lat, lng float64
	var found bool
	if s.rdb != nil {
		vals, rErr := s.rdb.HGetAll(ctx, riders.PosKey(*riderID)).Result()
		if rErr == nil && len(vals) > 0 {
			pLat, e1 := strconv.ParseFloat(vals["lat"], 64)
			pLng, e2 := strconv.ParseFloat(vals["lng"], 64)
			if e1 == nil && e2 == nil {
				lat, lng, found = pLat, pLng, true
				out.Source = "redis"
			}
		}
	}
	if !found && lastLat != nil && lastLng != nil {
		lat, lng, found = *lastLat, *lastLng, true
		out.Source = "postgres_snapshot"
	}
	if !found {
		out.Note = "rider coordinates not available yet"
		return out, nil
	}

	out.Lat = &lat
	out.Lng = &lng
	if status == "ASSIGNED" || status == "PICKED_UP" {
		targetLat, targetLng := delivLat, delivLng
		if status == "ASSIGNED" {
			targetLat, targetLng = restLat, restLng
		}
		dist := tracking.HaversineDistanceKm(lat, lng, targetLat, targetLng)
		eta := tracking.ComputeETASeconds(dist, s.avgSpeedKmh)
		distRounded := float64(int(dist*1000+0.5)) / 1000
		out.DistanceKm = &distRounded
		out.ETASeconds = &eta
	}
	return out, nil
}

func (s *Service) executeTool(ctx context.Context, name, orderID string, req Requester) (string, error) {
	var result any
	var err error
	switch name {
	case ToolGetOrderStatus:
		result, err = s.GetOrderStatus(ctx, orderID, req)
	case ToolGetDispatchTimeline:
		result, err = s.GetDispatchTimeline(ctx, orderID, req)
	case ToolGetRiderLiveLocation:
		result, err = s.GetRiderLiveLocation(ctx, orderID, req)
	default:
		return "", fmt.Errorf("unknown tool %q", name)
	}
	if err != nil {
		return "", err
	}
	b, err := json.Marshal(result)
	if err != nil {
		return "", fmt.Errorf("marshal tool result %s: %w", name, err)
	}
	return string(b), nil
}
