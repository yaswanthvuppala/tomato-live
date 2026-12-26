package orders

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"tomato-live/internal/auth"
	"tomato-live/internal/httputil"
)

const (
	createOrderEndpoint  = "POST /api/orders"
	idempotencyTTL       = 24 * time.Hour
	maxIdempotencyKeyLen = 255
	maxOrderItems        = 50
	pgErrUniqueViolation = "23505"
)

var (
	ErrValidation           = errors.New("validation error")
	ErrNotFound             = errors.New("not found")
	ErrConflict             = errors.New("conflict")
	ErrPaymentRequired      = errors.New("payment must succeed before accepting order")
	ErrIdempotencyKeyReused = errors.New("idempotency key reused with a different request payload")
)

// DispatchEnqueuer pushes newly READY orders onto the async dispatch queue after commit.
type DispatchEnqueuer interface {
	Enqueue(ctx context.Context, orderID string) error
}

// ActiveOrderTracker updates the rider's cached active_orders Redis set on order completion/cancellation.
type ActiveOrderTracker interface {
	RemoveActiveOrder(ctx context.Context, riderID, orderID string) error
}

// StatusEventPublisher broadcasts order lifecycle transitions to M5 Redis Pub/Sub tracking.
type StatusEventPublisher interface {
	PublishStatusEvent(ctx context.Context, orderID, status string, riderID *string, updatedAt time.Time) error
}

// Service implements M2 catalog, idempotent order creation, FSM transitions, and order reads.
type Service struct {
	pool      *pgxpool.Pool
	enqueuer  DispatchEnqueuer
	tracker   ActiveOrderTracker
	statusPub StatusEventPublisher
}

// NewService constructs an orders Service backed by PostgreSQL.
func NewService(pool *pgxpool.Pool) *Service {
	return &Service{pool: pool}
}

// SetDispatchEnqueuer attaches the async dispatch queue hook called after READY commits.
func (s *Service) SetDispatchEnqueuer(enqueuer DispatchEnqueuer) {
	s.enqueuer = enqueuer
}

// SetActiveOrderTracker attaches the Redis active_orders cache cleanup hook called after rider release commits.
func (s *Service) SetActiveOrderTracker(tracker ActiveOrderTracker) {
	s.tracker = tracker
}

// SetStatusEventPublisher attaches the M5 status event publisher called after status transition commits.
func (s *Service) SetStatusEventPublisher(pub StatusEventPublisher) {
	s.statusPub = pub
}

// Restaurant represents a row from restaurants.
type Restaurant struct {
	ID        string    `json:"id"`
	OwnerID   string    `json:"owner_id"`
	Name      string    `json:"name"`
	Lat       float64   `json:"lat"`
	Lng       float64   `json:"lng"`
	IsOpen    bool      `json:"is_open"`
	CreatedAt time.Time `json:"created_at"`
}

// MenuItem represents a row from menu_items.
type MenuItem struct {
	ID           string    `json:"id"`
	RestaurantID string    `json:"restaurant_id"`
	Name         string    `json:"name"`
	PricePaise   int64     `json:"price_paise"`
	IsAvailable  bool      `json:"is_available"`
	CreatedAt    time.Time `json:"created_at"`
}

// Order represents a row from orders hydrated with immutable order_items snapshots.
type Order struct {
	ID              string      `json:"id"`
	CustomerID      string      `json:"customer_id"`
	RestaurantID    string      `json:"restaurant_id"`
	RiderID         *string     `json:"rider_id"`
	Status          string      `json:"status"`
	TotalPaise      int64       `json:"total_paise"`
	DeliveryLat     float64     `json:"delivery_lat"`
	DeliveryLng     float64     `json:"delivery_lng"`
	DeliveryAddress string      `json:"delivery_address"`
	CreatedAt       time.Time   `json:"created_at"`
	PlacedAt        *time.Time  `json:"placed_at"`
	AcceptedAt      *time.Time  `json:"accepted_at"`
	ReadyAt         *time.Time  `json:"ready_at"`
	AssignedAt      *time.Time  `json:"assigned_at"`
	PickedUpAt      *time.Time  `json:"picked_up_at"`
	DeliveredAt     *time.Time  `json:"delivered_at"`
	CancelledAt     *time.Time  `json:"cancelled_at"`
	UpdatedAt       time.Time   `json:"updated_at"`
	Items           []OrderItem `json:"items"`
}

// OrderItem represents one immutable line-item snapshot in order_items.
type OrderItem struct {
	ID               string `json:"id"`
	OrderID          string `json:"order_id"`
	MenuItemID       string `json:"menu_item_id"`
	ItemNameSnapshot string `json:"item_name_snapshot"`
	UnitPricePaise   int64  `json:"unit_price_paise"`
	Quantity         int    `json:"quantity"`
}

// StatusHistoryEntry represents one append-only audit row in order_status_history.
type StatusHistoryEntry struct {
	ID         int64     `json:"id"`
	OrderID    string    `json:"order_id"`
	FromStatus *string   `json:"from_status"`
	ToStatus   string    `json:"to_status"`
	ActorID    *string   `json:"actor_id"`
	ActorRole  string    `json:"actor_role"`
	Reason     *string   `json:"reason"`
	CreatedAt  time.Time `json:"created_at"`
}

// CreateRestaurantRequest is the payload for POST /api/restaurants.
type CreateRestaurantRequest struct {
	Name    string  `json:"name"`
	Lat     float64 `json:"lat"`
	Lng     float64 `json:"lng"`
	IsOpen  *bool   `json:"is_open,omitempty"`
	OwnerID *string `json:"owner_id,omitempty"`
}

// CreateMenuItemRequest is the payload for POST /api/restaurants/{id}/menu.
type CreateMenuItemRequest struct {
	Name        string `json:"name"`
	PricePaise  int64  `json:"price_paise"`
	IsAvailable *bool  `json:"is_available,omitempty"`
}

// OrderItemInput requests one menu item and quantity in POST /api/orders.
// Client-sent prices are intentionally rejected by strict JSON decoding.
type OrderItemInput struct {
	MenuItemID string `json:"menu_item_id"`
	Quantity   int    `json:"quantity"`
}

// CreateOrderRequest is the payload for POST /api/orders.
type CreateOrderRequest struct {
	RestaurantID    string           `json:"restaurant_id"`
	DeliveryLat     float64          `json:"delivery_lat"`
	DeliveryLng     float64          `json:"delivery_lng"`
	DeliveryAddress string           `json:"delivery_address"`
	Items           []OrderItemInput `json:"items"`
}

// CreateOrderResult holds either a newly created order response or an idempotent replay.
type CreateOrderResult struct {
	StatusCode int
	RawJSON    []byte
	Replayed   bool
}

// TransitionStatusRequest is the payload for POST /api/orders/{id}/status.
type TransitionStatusRequest struct {
	Status string `json:"status"`
	Reason string `json:"reason,omitempty"`
}

type canonicalOrderPayload struct {
	RestaurantID    string           `json:"restaurant_id"`
	DeliveryLat     float64          `json:"delivery_lat"`
	DeliveryLng     float64          `json:"delivery_lng"`
	DeliveryAddress string           `json:"delivery_address"`
	Items           []OrderItemInput `json:"items"`
}

// ListRestaurants returns all open restaurants sorted alphabetically.
func (s *Service) ListRestaurants(ctx context.Context) ([]Restaurant, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, owner_id, name, lat, lng, is_open, created_at
		FROM restaurants
		WHERE is_open = TRUE
		ORDER BY name ASC, created_at ASC`)
	if err != nil {
		return nil, fmt.Errorf("list restaurants: %w", err)
	}
	defer rows.Close()

	list := make([]Restaurant, 0)
	for rows.Next() {
		var r Restaurant
		if err := rows.Scan(&r.ID, &r.OwnerID, &r.Name, &r.Lat, &r.Lng, &r.IsOpen, &r.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan restaurant: %w", err)
		}
		list = append(list, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate restaurants: %w", err)
	}
	return list, nil
}

// ListMenu returns all available menu items for an existing restaurant.
func (s *Service) ListMenu(ctx context.Context, restaurantID string) ([]MenuItem, error) {
	var exists bool
	if err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM restaurants WHERE id = $1)`, restaurantID).Scan(&exists); err != nil {
		return nil, fmt.Errorf("check restaurant exists: %w", err)
	}
	if !exists {
		return nil, fmt.Errorf("%w: restaurant not found", ErrNotFound)
	}

	rows, err := s.pool.Query(ctx, `
		SELECT id, restaurant_id, name, price_paise, is_available, created_at
		FROM menu_items
		WHERE restaurant_id = $1 AND is_available = TRUE
		ORDER BY name ASC, created_at ASC`,
		restaurantID,
	)
	if err != nil {
		return nil, fmt.Errorf("list menu items: %w", err)
	}
	defer rows.Close()

	items := make([]MenuItem, 0)
	for rows.Next() {
		var m MenuItem
		if err := rows.Scan(&m.ID, &m.RestaurantID, &m.Name, &m.PricePaise, &m.IsAvailable, &m.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan menu item: %w", err)
		}
		items = append(items, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate menu items: %w", err)
	}
	return items, nil
}

// CreateRestaurant creates a restaurant owned by the authenticated restaurant user (or admin-specified owner).
func (s *Service) CreateRestaurant(ctx context.Context, actorID, role string, req CreateRestaurantRequest) (Restaurant, error) {
	name := strings.TrimSpace(req.Name)
	if name == "" {
		return Restaurant{}, fmt.Errorf("%w: name is required", ErrValidation)
	}
	if !validCoords(req.Lat, req.Lng) {
		return Restaurant{}, fmt.Errorf("%w: coordinates out of valid WGS-84 range", ErrValidation)
	}

	ownerID := actorID
	if req.OwnerID != nil && strings.TrimSpace(*req.OwnerID) != "" {
		if role != auth.RoleAdmin {
			return Restaurant{}, fmt.Errorf("%w: only admin can assign owner_id", ErrForbidden)
		}
		parsed, err := httputil.ValidateUUID(*req.OwnerID)
		if err != nil {
			return Restaurant{}, fmt.Errorf("%w: invalid owner_id", ErrValidation)
		}
		ownerID = parsed
	}

	isOpen := true
	if req.IsOpen != nil {
		isOpen = *req.IsOpen
	}

	var rest Restaurant
	err := s.pool.QueryRow(ctx, `
		INSERT INTO restaurants (owner_id, name, lat, lng, is_open)
		VALUES ($1, $2, $3, $4, $5)
		RETURNING id, owner_id, name, lat, lng, is_open, created_at`,
		ownerID, name, req.Lat, req.Lng, isOpen,
	).Scan(&rest.ID, &rest.OwnerID, &rest.Name, &rest.Lat, &rest.Lng, &rest.IsOpen, &rest.CreatedAt)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23503" {
			return Restaurant{}, fmt.Errorf("%w: owner user not found", ErrNotFound)
		}
		return Restaurant{}, fmt.Errorf("insert restaurant: %w", err)
	}
	return rest, nil
}

// CreateMenuItem adds a menu item to a restaurant owned by actorID (or by admin).
func (s *Service) CreateMenuItem(ctx context.Context, actorID, role, restaurantID string, req CreateMenuItemRequest) (MenuItem, error) {
	name := strings.TrimSpace(req.Name)
	if name == "" {
		return MenuItem{}, fmt.Errorf("%w: name is required", ErrValidation)
	}
	if req.PricePaise < 0 {
		return MenuItem{}, fmt.Errorf("%w: price_paise must be >= 0", ErrValidation)
	}

	var ownerID string
	err := s.pool.QueryRow(ctx, `SELECT owner_id FROM restaurants WHERE id = $1`, restaurantID).Scan(&ownerID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return MenuItem{}, fmt.Errorf("%w: restaurant not found", ErrNotFound)
		}
		return MenuItem{}, fmt.Errorf("query restaurant owner: %w", err)
	}
	if role != auth.RoleAdmin && ownerID != actorID {
		return MenuItem{}, fmt.Errorf("%w: only the restaurant owner or admin can edit this menu", ErrForbidden)
	}

	isAvailable := true
	if req.IsAvailable != nil {
		isAvailable = *req.IsAvailable
	}

	var item MenuItem
	err = s.pool.QueryRow(ctx, `
		INSERT INTO menu_items (restaurant_id, name, price_paise, is_available)
		VALUES ($1, $2, $3, $4)
		RETURNING id, restaurant_id, name, price_paise, is_available, created_at`,
		restaurantID, name, req.PricePaise, isAvailable,
	).Scan(&item.ID, &item.RestaurantID, &item.Name, &item.PricePaise, &item.IsAvailable, &item.CreatedAt)
	if err != nil {
		return MenuItem{}, fmt.Errorf("insert menu item: %w", err)
	}
	return item, nil
}

// CreateOrder places a new order in PENDING_PAYMENT idempotently inside a single PostgreSQL transaction.
// Concurrent duplicates race on uq_idempotency_key_user_endpoint (23505): the losing transaction rolls back
// completely (leaving zero duplicate orders) and replays the committed response or returns 422 on hash mismatch.
func (s *Service) CreateOrder(ctx context.Context, customerID, idempotencyKey string, req CreateOrderRequest) (CreateOrderResult, error) {
	key := strings.TrimSpace(idempotencyKey)
	if key == "" {
		return CreateOrderResult{}, fmt.Errorf("%w: Idempotency-Key header is required", ErrValidation)
	}
	if len(key) > maxIdempotencyKeyLen {
		return CreateOrderResult{}, fmt.Errorf("%w: Idempotency-Key must be <= %d characters", ErrValidation, maxIdempotencyKeyLen)
	}

	canonical, err := normalizeCreateOrderRequest(req)
	if err != nil {
		return CreateOrderResult{}, err
	}
	requestHash, err := hashCanonicalRequest(canonical)
	if err != nil {
		return CreateOrderResult{}, fmt.Errorf("hash request: %w", err)
	}

	// Fast path: replay previously committed response without starting a write transaction.
	if res, found, err := s.lookupIdempotency(ctx, key, customerID, createOrderEndpoint, requestHash); err != nil {
		return CreateOrderResult{}, err
	} else if found {
		return res, nil
	}

	res, err := s.createOrderTx(ctx, customerID, key, requestHash, canonical)
	if err == nil {
		return res, nil
	}
	if !isUniqueViolation(err) {
		return CreateOrderResult{}, err
	}

	// A concurrent request with the same (key, user_id, endpoint) committed first.
	// Our transaction has already rolled back, so read and replay the winning outcome.
	if replay, found, lookupErr := s.lookupIdempotency(ctx, key, customerID, createOrderEndpoint, requestHash); lookupErr != nil {
		return CreateOrderResult{}, lookupErr
	} else if found {
		return replay, nil
	}

	// If the colliding row expired right between insert and lookup, clear it and retry once.
	if _, delErr := s.pool.Exec(ctx, `
		DELETE FROM idempotency_keys
		WHERE idempotency_key = $1 AND user_id = $2 AND endpoint = $3 AND expires_at <= NOW()`,
		key, customerID, createOrderEndpoint,
	); delErr != nil {
		return CreateOrderResult{}, fmt.Errorf("delete expired idempotency key: %w", delErr)
	}
	return s.createOrderTx(ctx, customerID, key, requestHash, canonical)
}

func (s *Service) createOrderTx(ctx context.Context, customerID, key, requestHash string, req canonicalOrderPayload) (CreateOrderResult, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return CreateOrderResult{}, fmt.Errorf("begin create order tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var isOpen bool
	err = tx.QueryRow(ctx, `SELECT is_open FROM restaurants WHERE id = $1`, req.RestaurantID).Scan(&isOpen)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return CreateOrderResult{}, fmt.Errorf("%w: restaurant not found", ErrNotFound)
		}
		return CreateOrderResult{}, fmt.Errorf("query restaurant: %w", err)
	}
	if !isOpen {
		return CreateOrderResult{}, fmt.Errorf("%w: restaurant is currently closed", ErrConflict)
	}

	itemIDs := make([]string, len(req.Items))
	for i, it := range req.Items {
		itemIDs[i] = it.MenuItemID
	}

	// Fetch authoritative menu prices from PostgreSQL (never trust client-sent prices).
	rows, err := tx.Query(ctx, `
		SELECT id, name, price_paise, is_available
		FROM menu_items
		WHERE restaurant_id = $1 AND id = ANY($2::uuid[])`,
		req.RestaurantID, itemIDs,
	)
	if err != nil {
		return CreateOrderResult{}, fmt.Errorf("query menu items: %w", err)
	}
	type catalogRow struct {
		name        string
		pricePaise  int64
		isAvailable bool
	}
	catalog := make(map[string]catalogRow, len(itemIDs))
	for rows.Next() {
		var id string
		var cr catalogRow
		if err := rows.Scan(&id, &cr.name, &cr.pricePaise, &cr.isAvailable); err != nil {
			rows.Close()
			return CreateOrderResult{}, fmt.Errorf("scan menu item: %w", err)
		}
		catalog[id] = cr
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return CreateOrderResult{}, fmt.Errorf("iterate menu items: %w", err)
	}

	var totalPaise int64
	for _, it := range req.Items {
		cr, ok := catalog[it.MenuItemID]
		if !ok {
			return CreateOrderResult{}, fmt.Errorf("%w: menu item %s not found in restaurant", ErrValidation, it.MenuItemID)
		}
		if !cr.isAvailable {
			return CreateOrderResult{}, fmt.Errorf("%w: menu item %q is currently unavailable", ErrConflict, cr.name)
		}
		if cr.pricePaise > 0 && int64(it.Quantity) > math.MaxInt64/cr.pricePaise {
			return CreateOrderResult{}, fmt.Errorf("%w: order total overflow", ErrValidation)
		}
		lineTotal := cr.pricePaise * int64(it.Quantity)
		if totalPaise > math.MaxInt64-lineTotal {
			return CreateOrderResult{}, fmt.Errorf("%w: order total overflow", ErrValidation)
		}
		totalPaise += lineTotal
	}

	var order Order
	err = tx.QueryRow(ctx, `
		INSERT INTO orders (
			customer_id, restaurant_id, status, total_paise,
			delivery_lat, delivery_lng, delivery_address
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		RETURNING
			id, customer_id, restaurant_id, rider_id, status, total_paise,
			delivery_lat, delivery_lng, delivery_address,
			created_at, placed_at, accepted_at, ready_at, assigned_at,
			picked_up_at, delivered_at, cancelled_at, updated_at`,
		customerID, req.RestaurantID, StatusPendingPayment, totalPaise,
		req.DeliveryLat, req.DeliveryLng, req.DeliveryAddress,
	).Scan(
		&order.ID, &order.CustomerID, &order.RestaurantID, &order.RiderID, &order.Status, &order.TotalPaise,
		&order.DeliveryLat, &order.DeliveryLng, &order.DeliveryAddress,
		&order.CreatedAt, &order.PlacedAt, &order.AcceptedAt, &order.ReadyAt, &order.AssignedAt,
		&order.PickedUpAt, &order.DeliveredAt, &order.CancelledAt, &order.UpdatedAt,
	)
	if err != nil {
		return CreateOrderResult{}, fmt.Errorf("insert order: %w", err)
	}

	order.Items = make([]OrderItem, 0, len(req.Items))
	for _, it := range req.Items {
		cr := catalog[it.MenuItemID]
		var saved OrderItem
		err = tx.QueryRow(ctx, `
			INSERT INTO order_items (order_id, menu_item_id, item_name_snapshot, unit_price_paise, quantity)
			VALUES ($1, $2, $3, $4, $5)
			RETURNING id, order_id, menu_item_id, item_name_snapshot, unit_price_paise, quantity`,
			order.ID, it.MenuItemID, cr.name, cr.pricePaise, it.Quantity,
		).Scan(&saved.ID, &saved.OrderID, &saved.MenuItemID, &saved.ItemNameSnapshot, &saved.UnitPricePaise, &saved.Quantity)
		if err != nil {
			return CreateOrderResult{}, fmt.Errorf("insert order item: %w", err)
		}
		order.Items = append(order.Items, saved)
	}

	// Create 1:1 pending payment ledger row so M6 webhook can settle it cleanly.
	if _, err := tx.Exec(ctx, `
		INSERT INTO payments (order_id, amount_paise, currency, status)
		VALUES ($1, $2, 'INR', 'PENDING')`,
		order.ID, totalPaise,
	); err != nil {
		return CreateOrderResult{}, fmt.Errorf("insert pending payment: %w", err)
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO order_status_history (order_id, from_status, to_status, actor_id, actor_role, reason)
		VALUES ($1, NULL, $2, $3, $4, 'order created')`,
		order.ID, StatusPendingPayment, customerID, auth.RoleCustomer,
	); err != nil {
		return CreateOrderResult{}, fmt.Errorf("insert initial order history: %w", err)
	}

	rawResp, err := json.Marshal(order)
	if err != nil {
		return CreateOrderResult{}, fmt.Errorf("marshal order response: %w", err)
	}

	const statusCode = 201
	expiresAt := time.Now().UTC().Add(idempotencyTTL)
	if _, err := tx.Exec(ctx, `
		INSERT INTO idempotency_keys (
			idempotency_key, user_id, endpoint, request_hash, status_code, response_body, expires_at
		)
		VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7)`,
		key, customerID, createOrderEndpoint, requestHash, statusCode, rawResp, expiresAt,
	); err != nil {
		// Return raw pg error unwrapped-compatible via %w so errors.As catches 23505 cleanly.
		return CreateOrderResult{}, fmt.Errorf("insert idempotency key: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return CreateOrderResult{}, fmt.Errorf("commit create order tx: %w", err)
	}
	return CreateOrderResult{
		StatusCode: statusCode,
		RawJSON:    rawResp,
		Replayed:   false,
	}, nil
}

func (s *Service) lookupIdempotency(ctx context.Context, key, userID, endpoint, requestHash string) (CreateOrderResult, bool, error) {
	var storedHash string
	var statusCode int
	var rawBody []byte
	err := s.pool.QueryRow(ctx, `
		SELECT request_hash, status_code, response_body
		FROM idempotency_keys
		WHERE idempotency_key = $1 AND user_id = $2 AND endpoint = $3 AND expires_at > NOW()`,
		key, userID, endpoint,
	).Scan(&storedHash, &statusCode, &rawBody)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return CreateOrderResult{}, false, nil
		}
		return CreateOrderResult{}, false, fmt.Errorf("lookup idempotency key: %w", err)
	}
	if storedHash != requestHash {
		return CreateOrderResult{}, true, ErrIdempotencyKeyReused
	}
	return CreateOrderResult{
		StatusCode: statusCode,
		RawJSON:    rawBody,
		Replayed:   true,
	}, true, nil
}

// TransitionOrderStatus advances an order using the explicit FSM and conditional UPDATE
// (checking RowsAffected() == 1) plus an append-only order_status_history entry in one tx.
// Global lock order: riders -> dispatch_offers -> orders -> payments.
func (s *Service) TransitionOrderStatus(ctx context.Context, actorID, role, orderID string, req TransitionStatusRequest) (Order, error) {
	toStatus := strings.ToUpper(strings.TrimSpace(req.Status))
	if !IsValidStatus(toStatus) {
		return Order{}, fmt.Errorf("%w: %q", ErrInvalidStatus, req.Status)
	}
	reason := nullableTrimmed(req.Reason)

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Order{}, fmt.Errorf("begin status transition tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Initial non-locking read to authorize ownership and inspect current state.
	meta, err := loadOrderAuthMeta(ctx, tx, orderID)
	if err != nil {
		return Order{}, err
	}
	if !canAccessOrder(actorID, role, meta) {
		return Order{}, fmt.Errorf("%w: you do not have access to this order", ErrForbidden)
	}

	timestampCol, err := ValidateTransition(meta.status, toStatus, role, true)
	if err != nil {
		return Order{}, err
	}

	// Lock riders BEFORE updating orders when completing or cancelling an assigned order.
	releaseRider := meta.riderID != nil &&
		((meta.status == StatusPickedUp && toStatus == StatusDelivered) ||
			(meta.status == StatusAssigned && toStatus == StatusCancelled))
	if releaseRider {
		var activeOrders, capacity int
		var riderStatus string
		if err := tx.QueryRow(ctx, `
			SELECT active_orders, capacity, status
			FROM riders
			WHERE id = $1
			FOR UPDATE`,
			*meta.riderID,
		).Scan(&activeOrders, &capacity, &riderStatus); err != nil {
			return Order{}, fmt.Errorf("lock rider row: %w", err)
		}
	}

	// Lock order: riders -> dispatch_offers -> orders -> payments.
	// When accepting (PLACED -> ACCEPTED), lock orders BEFORE payments to match
	// internal/payments/webhook.go and prevent AB-BA deadlocks under concurrent webhooks.
	if toStatus == StatusAccepted {
		var lockedStatus string
		err := tx.QueryRow(ctx, `
			SELECT status
			FROM orders
			WHERE id = $1
			FOR UPDATE`,
			orderID,
		).Scan(&lockedStatus)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return Order{}, fmt.Errorf("%w: order not found", ErrNotFound)
			}
			return Order{}, fmt.Errorf("lock order row for accept: %w", err)
		}
		if lockedStatus != meta.status {
			return Order{}, fmt.Errorf("%w: order state changed concurrently", ErrConflict)
		}

		var paymentStatus string
		err = tx.QueryRow(ctx, `
			SELECT status
			FROM payments
			WHERE order_id = $1
			FOR UPDATE`,
			orderID,
		).Scan(&paymentStatus)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return Order{}, ErrPaymentRequired
			}
			return Order{}, fmt.Errorf("lock payment row for accept: %w", err)
		}
		if paymentStatus != "SUCCEEDED" {
			return Order{}, fmt.Errorf("%w: payment status is %s", ErrPaymentRequired, paymentStatus)
		}
	}

	// Lock order: riders -> dispatch_offers -> orders -> payments.
	// Expire any PENDING offer before updating orders when cancelling a READY order.
	if meta.status == StatusReady && toStatus == StatusCancelled {
		if _, err := tx.Exec(ctx, `
			UPDATE dispatch_offers
			SET status = 'EXPIRED', responded_at = NOW()
			WHERE order_id = $1 AND status = 'PENDING'`,
			orderID,
		); err != nil {
			return Order{}, fmt.Errorf("expire pending dispatch offers on cancel: %w", err)
		}
	}

	order, err := applyConditionalStatusUpdate(ctx, tx, orderID, meta.status, toStatus, timestampCol, meta.riderID)
	if err != nil {
		return Order{}, err
	}

	if releaseRider {
		tag, err := tx.Exec(ctx, `
			UPDATE riders
			SET active_orders = active_orders - 1,
			    status = CASE
			        WHEN status = 'BUSY' AND (active_orders - 1) < capacity THEN 'AVAILABLE'
			        ELSE status
			    END,
			    updated_at = NOW()
			WHERE id = $1 AND active_orders > 0`,
			*meta.riderID,
		)
		if err != nil {
			return Order{}, fmt.Errorf("decrement rider active_orders: %w", err)
		}
		if tag.RowsAffected() != 1 {
			return Order{}, fmt.Errorf("%w: rider active_orders could not be decremented", ErrConflict)
		}
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO order_status_history (order_id, from_status, to_status, actor_id, actor_role, reason)
		VALUES ($1, $2, $3, $4, $5, $6)`,
		orderID, meta.status, toStatus, actorID, role, reason,
	); err != nil {
		return Order{}, fmt.Errorf("insert status history: %w", err)
	}

	items, err := loadOrderItems(ctx, tx, orderID)
	if err != nil {
		return Order{}, err
	}
	order.Items = items

	if err := tx.Commit(ctx); err != nil {
		return Order{}, fmt.Errorf("commit status transition tx: %w", err)
	}

	// Never run dispatch inside the HTTP handler: enqueue only AFTER the READY commit succeeds.
	if toStatus == StatusReady && s.enqueuer != nil {
		enqCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := s.enqueuer.Enqueue(enqCtx, orderID); err != nil {
			slog.Error("failed to enqueue READY order for dispatch", "order_id", orderID, "error", err)
		}
		cancel()
	}

	if releaseRider && s.tracker != nil {
		trackCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := s.tracker.RemoveActiveOrder(trackCtx, *meta.riderID, orderID); err != nil {
			slog.Warn("failed to remove active order from redis cache", "rider_id", *meta.riderID, "order_id", orderID, "error", err)
		}
		cancel()
	}

	if s.statusPub != nil {
		pubCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := s.statusPub.PublishStatusEvent(pubCtx, orderID, toStatus, order.RiderID, order.UpdatedAt); err != nil {
			slog.Warn("failed to publish status tracking event", "order_id", orderID, "status", toStatus, "error", err)
		}
		cancel()
	}
	return order, nil
}

// GetOrder returns the full order and line-item snapshots if the caller is authorized.
func (s *Service) GetOrder(ctx context.Context, actorID, role, orderID string) (Order, error) {
	meta, err := loadOrderAuthMeta(ctx, s.pool, orderID)
	if err != nil {
		return Order{}, err
	}
	if !canAccessOrder(actorID, role, meta) {
		return Order{}, fmt.Errorf("%w: you do not have access to this order", ErrForbidden)
	}

	var order Order
	err = s.pool.QueryRow(ctx, `
		SELECT
			id, customer_id, restaurant_id, rider_id, status, total_paise,
			delivery_lat, delivery_lng, delivery_address,
			created_at, placed_at, accepted_at, ready_at, assigned_at,
			picked_up_at, delivered_at, cancelled_at, updated_at
		FROM orders
		WHERE id = $1`,
		orderID,
	).Scan(
		&order.ID, &order.CustomerID, &order.RestaurantID, &order.RiderID, &order.Status, &order.TotalPaise,
		&order.DeliveryLat, &order.DeliveryLng, &order.DeliveryAddress,
		&order.CreatedAt, &order.PlacedAt, &order.AcceptedAt, &order.ReadyAt, &order.AssignedAt,
		&order.PickedUpAt, &order.DeliveredAt, &order.CancelledAt, &order.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Order{}, fmt.Errorf("%w: order not found", ErrNotFound)
		}
		return Order{}, fmt.Errorf("query order: %w", err)
	}

	items, err := loadOrderItems(ctx, s.pool, orderID)
	if err != nil {
		return Order{}, err
	}
	order.Items = items
	return order, nil
}

// GetOrderHistory returns chronological status audit history if the caller is authorized.
func (s *Service) GetOrderHistory(ctx context.Context, actorID, role, orderID string) ([]StatusHistoryEntry, error) {
	meta, err := loadOrderAuthMeta(ctx, s.pool, orderID)
	if err != nil {
		return nil, err
	}
	if !canAccessOrder(actorID, role, meta) {
		return nil, fmt.Errorf("%w: you do not have access to this order", ErrForbidden)
	}

	rows, err := s.pool.Query(ctx, `
		SELECT id, order_id, from_status, to_status, actor_id, actor_role, reason, created_at
		FROM order_status_history
		WHERE order_id = $1
		ORDER BY created_at ASC, id ASC`,
		orderID,
	)
	if err != nil {
		return nil, fmt.Errorf("query order history: %w", err)
	}
	defer rows.Close()

	history := make([]StatusHistoryEntry, 0)
	for rows.Next() {
		var h StatusHistoryEntry
		if err := rows.Scan(&h.ID, &h.OrderID, &h.FromStatus, &h.ToStatus, &h.ActorID, &h.ActorRole, &h.Reason, &h.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan order history: %w", err)
		}
		history = append(history, h)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate order history: %w", err)
	}
	return history, nil
}

type queryRower interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type queryer interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

type orderAuthMeta struct {
	customerID        string
	restaurantOwnerID string
	riderID           *string
	riderUserID       *string
	status            string
}

func loadOrderAuthMeta(ctx context.Context, q queryRower, orderID string) (orderAuthMeta, error) {
	var meta orderAuthMeta
	err := q.QueryRow(ctx, `
		SELECT o.customer_id, rest.owner_id, o.rider_id, rd.user_id, o.status
		FROM orders o
		JOIN restaurants rest ON rest.id = o.restaurant_id
		LEFT JOIN riders rd ON rd.id = o.rider_id
		WHERE o.id = $1`,
		orderID,
	).Scan(&meta.customerID, &meta.restaurantOwnerID, &meta.riderID, &meta.riderUserID, &meta.status)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return orderAuthMeta{}, fmt.Errorf("%w: order not found", ErrNotFound)
		}
		return orderAuthMeta{}, fmt.Errorf("query order metadata: %w", err)
	}
	return meta, nil
}

func canAccessOrder(actorID, role string, meta orderAuthMeta) bool {
	switch role {
	case auth.RoleAdmin:
		return true
	case auth.RoleCustomer:
		return meta.customerID == actorID
	case auth.RoleRestaurant:
		return meta.restaurantOwnerID == actorID
	case auth.RoleRider:
		return meta.riderUserID != nil && *meta.riderUserID == actorID
	default:
		return false
	}
}

func applyConditionalStatusUpdate(ctx context.Context, tx pgx.Tx, orderID, fromStatus, toStatus, timestampCol string, expectedRiderID *string) (Order, error) {
	var query string
	// Explicit switch over FSM-owned constant column names avoids dynamic SQL interpolation.
	switch timestampCol {
	case "placed_at":
		query = `
			UPDATE orders
			SET status = $1, placed_at = COALESCE(placed_at, NOW()), updated_at = NOW()
			WHERE id = $2 AND status = $3 AND rider_id IS NOT DISTINCT FROM $4
			RETURNING id, customer_id, restaurant_id, rider_id, status, total_paise,
			          delivery_lat, delivery_lng, delivery_address,
			          created_at, placed_at, accepted_at, ready_at, assigned_at,
			          picked_up_at, delivered_at, cancelled_at, updated_at`
	case "accepted_at":
		query = `
			UPDATE orders
			SET status = $1, accepted_at = COALESCE(accepted_at, NOW()), updated_at = NOW()
			WHERE id = $2 AND status = $3 AND rider_id IS NOT DISTINCT FROM $4
			RETURNING id, customer_id, restaurant_id, rider_id, status, total_paise,
			          delivery_lat, delivery_lng, delivery_address,
			          created_at, placed_at, accepted_at, ready_at, assigned_at,
			          picked_up_at, delivered_at, cancelled_at, updated_at`
	case "ready_at":
		query = `
			UPDATE orders
			SET status = $1, ready_at = COALESCE(ready_at, NOW()), updated_at = NOW()
			WHERE id = $2 AND status = $3 AND rider_id IS NOT DISTINCT FROM $4
			RETURNING id, customer_id, restaurant_id, rider_id, status, total_paise,
			          delivery_lat, delivery_lng, delivery_address,
			          created_at, placed_at, accepted_at, ready_at, assigned_at,
			          picked_up_at, delivered_at, cancelled_at, updated_at`
	case "picked_up_at":
		query = `
			UPDATE orders
			SET status = $1, picked_up_at = COALESCE(picked_up_at, NOW()), updated_at = NOW()
			WHERE id = $2 AND status = $3 AND rider_id IS NOT DISTINCT FROM $4
			RETURNING id, customer_id, restaurant_id, rider_id, status, total_paise,
			          delivery_lat, delivery_lng, delivery_address,
			          created_at, placed_at, accepted_at, ready_at, assigned_at,
			          picked_up_at, delivered_at, cancelled_at, updated_at`
	case "delivered_at":
		query = `
			UPDATE orders
			SET status = $1, delivered_at = COALESCE(delivered_at, NOW()), updated_at = NOW()
			WHERE id = $2 AND status = $3 AND rider_id IS NOT DISTINCT FROM $4
			RETURNING id, customer_id, restaurant_id, rider_id, status, total_paise,
			          delivery_lat, delivery_lng, delivery_address,
			          created_at, placed_at, accepted_at, ready_at, assigned_at,
			          picked_up_at, delivered_at, cancelled_at, updated_at`
	case "cancelled_at":
		query = `
			UPDATE orders
			SET status = $1, cancelled_at = COALESCE(cancelled_at, NOW()), updated_at = NOW()
			WHERE id = $2 AND status = $3 AND rider_id IS NOT DISTINCT FROM $4
			RETURNING id, customer_id, restaurant_id, rider_id, status, total_paise,
			          delivery_lat, delivery_lng, delivery_address,
			          created_at, placed_at, accepted_at, ready_at, assigned_at,
			          picked_up_at, delivered_at, cancelled_at, updated_at`
	default:
		return Order{}, fmt.Errorf("%w: unsupported timestamp column %q", ErrInvalidTransition, timestampCol)
	}

	var order Order
	err := tx.QueryRow(ctx, query, toStatus, orderID, fromStatus, expectedRiderID).Scan(
		&order.ID, &order.CustomerID, &order.RestaurantID, &order.RiderID, &order.Status, &order.TotalPaise,
		&order.DeliveryLat, &order.DeliveryLng, &order.DeliveryAddress,
		&order.CreatedAt, &order.PlacedAt, &order.AcceptedAt, &order.ReadyAt, &order.AssignedAt,
		&order.PickedUpAt, &order.DeliveredAt, &order.CancelledAt, &order.UpdatedAt,
	)
	if err != nil {
		// QueryRow returns pgx.ErrNoRows when RowsAffected() == 0 on UPDATE ... RETURNING.
		if errors.Is(err, pgx.ErrNoRows) {
			return Order{}, fmt.Errorf("%w: order state changed concurrently", ErrConflict)
		}
		return Order{}, fmt.Errorf("update order status: %w", err)
	}
	return order, nil
}

func loadOrderItems(ctx context.Context, q queryer, orderID string) ([]OrderItem, error) {
	rows, err := q.Query(ctx, `
		SELECT id, order_id, menu_item_id, item_name_snapshot, unit_price_paise, quantity
		FROM order_items
		WHERE order_id = $1
		ORDER BY id ASC`,
		orderID,
	)
	if err != nil {
		return nil, fmt.Errorf("query order items: %w", err)
	}
	defer rows.Close()

	items := make([]OrderItem, 0)
	for rows.Next() {
		var it OrderItem
		if err := rows.Scan(&it.ID, &it.OrderID, &it.MenuItemID, &it.ItemNameSnapshot, &it.UnitPricePaise, &it.Quantity); err != nil {
			return nil, fmt.Errorf("scan order item: %w", err)
		}
		items = append(items, it)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate order items: %w", err)
	}
	return items, nil
}

func normalizeCreateOrderRequest(req CreateOrderRequest) (canonicalOrderPayload, error) {
	restID, err := httputil.ValidateUUID(req.RestaurantID)
	if err != nil {
		return canonicalOrderPayload{}, fmt.Errorf("%w: invalid restaurant_id", ErrValidation)
	}
	if !validCoords(req.DeliveryLat, req.DeliveryLng) {
		return canonicalOrderPayload{}, fmt.Errorf("%w: delivery coordinates out of valid WGS-84 range", ErrValidation)
	}
	address := strings.TrimSpace(req.DeliveryAddress)
	if address == "" {
		return canonicalOrderPayload{}, fmt.Errorf("%w: delivery_address is required", ErrValidation)
	}
	if len(req.Items) == 0 || len(req.Items) > maxOrderItems {
		return canonicalOrderPayload{}, fmt.Errorf("%w: items must contain between 1 and %d entries", ErrValidation, maxOrderItems)
	}

	seen := make(map[string]bool, len(req.Items))
	normalizedItems := make([]OrderItemInput, len(req.Items))
	for i, it := range req.Items {
		itemID, err := httputil.ValidateUUID(it.MenuItemID)
		if err != nil {
			return canonicalOrderPayload{}, fmt.Errorf("%w: invalid menu_item_id at index %d", ErrValidation, i)
		}
		if seen[itemID] {
			return canonicalOrderPayload{}, fmt.Errorf("%w: duplicate menu_item_id %s", ErrValidation, itemID)
		}
		if it.Quantity <= 0 {
			return canonicalOrderPayload{}, fmt.Errorf("%w: quantity must be > 0 for menu_item_id %s", ErrValidation, itemID)
		}
		seen[itemID] = true
		normalizedItems[i] = OrderItemInput{
			MenuItemID: itemID,
			Quantity:   it.Quantity,
		}
	}

	// Sort items deterministically so reordered JSON item arrays hash identically.
	sort.Slice(normalizedItems, func(i, j int) bool {
		return normalizedItems[i].MenuItemID < normalizedItems[j].MenuItemID
	})

	return canonicalOrderPayload{
		RestaurantID:    restID,
		DeliveryLat:     req.DeliveryLat,
		DeliveryLng:     req.DeliveryLng,
		DeliveryAddress: address,
		Items:           normalizedItems,
	}, nil
}

func hashCanonicalRequest(p canonicalOrderPayload) (string, error) {
	b, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

func validCoords(lat, lng float64) bool {
	return !math.IsNaN(lat) && !math.IsNaN(lng) &&
		lat >= -90 && lat <= 90 && lng >= -180 && lng <= 180
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == pgErrUniqueViolation
}

// MarshalJSON emits both total_paise and total (identical minor-unit integer paise)
// so automated clients reading order.total and existing consumers reading total_paise both succeed.
func (o Order) MarshalJSON() ([]byte, error) {
	type orderAlias Order
	return json.Marshal(struct {
		orderAlias
		Total int64 `json:"total"`
	}{
		orderAlias: orderAlias(o),
		Total:      o.TotalPaise,
	})
}

func nullableTrimmed(s string) *string {
	t := strings.TrimSpace(s)
	if t == "" {
		return nil
	}
	return &t
}
