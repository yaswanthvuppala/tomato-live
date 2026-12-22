package auth

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	maxEvalActorsPerType  = 100
	defaultRiderCapacity  = 2
	maxEvalRiderCapacity  = 20
	evalCoordOffsetStep   = 0.0005 // ~55 meters near the requested center
	defaultEvalMenuItem   = "Margherita Pizza"
	defaultEvalMenuPaise  = int64(29900)
	pgErrUniqueViolation  = "23505"
)

var (
	ErrValidation         = errors.New("validation error")
	ErrEmailTaken         = errors.New("email already registered")
	ErrInvalidCredentials = errors.New("invalid email or password")
	ErrForbiddenRole      = errors.New("role not allowed for self-registration")
)

// RiderSeeder optionally populates Redis GEO/heartbeat/ownership keys for newly created eval riders.
type RiderSeeder interface {
	SeedActorLocation(ctx context.Context, riderID, userID string, lat, lng float64) error
}

// Service implements M1 authentication, registration, and eval actor provisioning.
type Service struct {
	pool        *pgxpool.Pool
	signer      *Signer
	riderSeeder RiderSeeder
}

// NewService constructs an auth Service backed by PostgreSQL and an HS256 JWT Signer.
func NewService(pool *pgxpool.Pool, signer *Signer) *Service {
	return &Service{
		pool:   pool,
		signer: signer,
	}
}

// SetRiderSeeder attaches an optional Redis seeder invoked after eval actor commits.
func (s *Service) SetRiderSeeder(seeder RiderSeeder) {
	s.riderSeeder = seeder
}

// UserDTO represents public user fields returned by auth endpoints (never password_hash).
type UserDTO struct {
	ID      string  `json:"id"`
	Email   string  `json:"email"`
	Name    string  `json:"name"`
	Role    string  `json:"role"`
	RiderID *string `json:"rider_id,omitempty"`
}

// RegisterRequest is the JSON payload for POST /api/auth/register.
type RegisterRequest struct {
	Email    string `json:"email"`
	Password string `json:"password"`
	Name     string `json:"name"`
	Role     string `json:"role"`
}

// LoginRequest is the JSON payload for POST /api/auth/login.
type LoginRequest struct {
	Email    string `json:"email"`
	Password string `json:"password"`
}

// AuthResponse is returned by POST /api/auth/register and POST /api/auth/login.
type AuthResponse struct {
	User  UserDTO `json:"user"`
	Token string  `json:"token"`
}

// EvalActorsRequest matches the locked POST /api/eval/actors request contract.
type EvalActorsRequest struct {
	Riders        int        `json:"riders"`
	Restaurants   int        `json:"restaurants"`
	Customers     int        `json:"customers"`
	Near          EvalCoords `json:"near"`
	RiderCapacity int        `json:"rider_capacity"`
}

// EvalCoords holds WGS-84 coordinates around which eval riders/restaurants are placed.
type EvalCoords struct {
	Lat float64 `json:"lat"`
	Lng float64 `json:"lng"`
}

// EvalActorsResponse matches the locked POST /api/eval/actors response contract.
type EvalActorsResponse struct {
	Riders      []EvalRiderActor      `json:"riders"`
	Restaurants []EvalRestaurantActor `json:"restaurants"`
	Customers   []EvalCustomerActor   `json:"customers"`
}

// EvalRiderActor represents one provisioned rider returned by POST /api/eval/actors.
type EvalRiderActor struct {
	ID       string `json:"id"`
	Token    string `json:"token"`
	Capacity int    `json:"capacity"`
}

// EvalRestaurantActor represents one provisioned restaurant returned by POST /api/eval/actors.
type EvalRestaurantActor struct {
	ID    string `json:"id"`
	Token string `json:"token"`
}

// EvalCustomerActor represents one provisioned customer returned by POST /api/eval/actors.
type EvalCustomerActor struct {
	ID    string `json:"id"`
	Token string `json:"token"`
}

// Register creates a user (and a rider profile if role == "rider") atomically and returns a JWT.
func (s *Service) Register(ctx context.Context, req RegisterRequest) (AuthResponse, error) {
	email := strings.ToLower(strings.TrimSpace(req.Email))
	name := strings.TrimSpace(req.Name)
	role := strings.ToLower(strings.TrimSpace(req.Role))

	if err := validateEmail(email); err != nil {
		return AuthResponse{}, err
	}
	if name == "" {
		return AuthResponse{}, fmt.Errorf("%w: name is required", ErrValidation)
	}
	if role == RoleAdmin {
		return AuthResponse{}, fmt.Errorf("%w: cannot self-register as admin", ErrForbiddenRole)
	}
	if !IsValidRole(role) {
		return AuthResponse{}, fmt.Errorf("%w: role must be customer, restaurant, or rider", ErrValidation)
	}

	hash, err := HashPassword(req.Password)
	if err != nil {
		return AuthResponse{}, fmt.Errorf("%w: %v", ErrValidation, err)
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return AuthResponse{}, fmt.Errorf("begin register tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var user UserDTO
	err = tx.QueryRow(ctx, `
		INSERT INTO users (email, password_hash, name, role)
		VALUES ($1, $2, $3, $4)
		RETURNING id, email, name, role`,
		email, hash, name, role,
	).Scan(&user.ID, &user.Email, &user.Name, &user.Role)
	if err != nil {
		if isUniqueViolation(err) {
			return AuthResponse{}, ErrEmailTaken
		}
		return AuthResponse{}, fmt.Errorf("insert user: %w", err)
	}

	if role == RoleRider {
		var riderID string
		err = tx.QueryRow(ctx, `
			INSERT INTO riders (user_id, vehicle_type, status, active_orders, capacity)
			VALUES ($1, 'bike', 'OFFLINE', 0, $2)
			RETURNING id`,
			user.ID, defaultRiderCapacity,
		).Scan(&riderID)
		if err != nil {
			return AuthResponse{}, fmt.Errorf("insert rider profile: %w", err)
		}
		user.RiderID = &riderID
	}

	if err := tx.Commit(ctx); err != nil {
		return AuthResponse{}, fmt.Errorf("commit register tx: %w", err)
	}

	token, err := s.signer.Sign(user.ID, user.Role)
	if err != nil {
		return AuthResponse{}, fmt.Errorf("sign token: %w", err)
	}
	return AuthResponse{User: user, Token: token}, nil
}

// Login verifies credentials by case-insensitive email lookup and returns a signed JWT.
func (s *Service) Login(ctx context.Context, req LoginRequest) (AuthResponse, error) {
	email := strings.ToLower(strings.TrimSpace(req.Email))
	if email == "" || req.Password == "" {
		return AuthResponse{}, ErrInvalidCredentials
	}

	var user UserDTO
	var hash string
	err := s.pool.QueryRow(ctx, `
		SELECT u.id, u.email, u.name, u.role, u.password_hash, r.id
		FROM users u
		LEFT JOIN riders r ON r.user_id = u.id
		WHERE LOWER(u.email) = LOWER($1)`,
		email,
	).Scan(&user.ID, &user.Email, &user.Name, &user.Role, &hash, &user.RiderID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return AuthResponse{}, ErrInvalidCredentials
		}
		return AuthResponse{}, fmt.Errorf("query user by email: %w", err)
	}

	if err := CheckPassword(hash, req.Password); err != nil {
		return AuthResponse{}, ErrInvalidCredentials
	}

	token, err := s.signer.Sign(user.ID, user.Role)
	if err != nil {
		return AuthResponse{}, fmt.Errorf("sign token: %w", err)
	}
	return AuthResponse{User: user, Token: token}, nil
}

// CreateEvalActors provisions riders, restaurants (with default menu item), and customers
// atomically in PostgreSQL and returns signed JWTs matching the locked eval contract.
// Day 3 extends this path (or adds a Redis seeder hook) to populate riders:geo and heartbeat keys.
func (s *Service) CreateEvalActors(ctx context.Context, req EvalActorsRequest) (EvalActorsResponse, error) {
	if req.Riders < 0 || req.Riders > maxEvalActorsPerType {
		return EvalActorsResponse{}, fmt.Errorf("%w: riders must be between 0 and %d", ErrValidation, maxEvalActorsPerType)
	}
	if req.Restaurants < 0 || req.Restaurants > maxEvalActorsPerType {
		return EvalActorsResponse{}, fmt.Errorf("%w: restaurants must be between 0 and %d", ErrValidation, maxEvalActorsPerType)
	}
	if req.Customers < 0 || req.Customers > maxEvalActorsPerType {
		return EvalActorsResponse{}, fmt.Errorf("%w: customers must be between 0 and %d", ErrValidation, maxEvalActorsPerType)
	}

	capacity := req.RiderCapacity
	if capacity == 0 {
		capacity = defaultRiderCapacity
	}
	if capacity < 0 || capacity > maxEvalRiderCapacity {
		return EvalActorsResponse{}, fmt.Errorf("%w: rider_capacity must be between 1 and %d", ErrValidation, maxEvalRiderCapacity)
	}
	if req.Near.Lat < -90 || req.Near.Lat > 90 || req.Near.Lng < -180 || req.Near.Lng > 180 {
		return EvalActorsResponse{}, fmt.Errorf("%w: near coordinates out of valid WGS-84 range", ErrValidation)
	}

	batchID, err := randomHex(8)
	if err != nil {
		return EvalActorsResponse{}, fmt.Errorf("generate batch id: %w", err)
	}
	// Hash one random password per batch so provisioning many actors stays fast while storing real bcrypt hashes.
	randSecret, err := randomHex(16)
	if err != nil {
		return EvalActorsResponse{}, fmt.Errorf("generate eval password: %w", err)
	}
	passwordHash, err := HashPassword(randSecret)
	if err != nil {
		return EvalActorsResponse{}, fmt.Errorf("hash eval password: %w", err)
	}

	resp := EvalActorsResponse{
		Riders:      make([]EvalRiderActor, 0, req.Riders),
		Restaurants: make([]EvalRestaurantActor, 0, req.Restaurants),
		Customers:   make([]EvalCustomerActor, 0, req.Customers),
	}

	type riderSeed struct {
		riderID string
		userID  string
		lat     float64
		lng     float64
	}
	seeds := make([]riderSeed, 0, req.Riders)

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return EvalActorsResponse{}, fmt.Errorf("begin eval actors tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	for i := 0; i < req.Riders; i++ {
		email := fmt.Sprintf("eval-rider-%s-%d@tomato.local", batchID, i)
		name := fmt.Sprintf("Eval Rider %d", i+1)

		var userID string
		if err := tx.QueryRow(ctx, `
			INSERT INTO users (email, password_hash, name, role)
			VALUES ($1, $2, $3, 'rider')
			RETURNING id`,
			email, passwordHash, name,
		).Scan(&userID); err != nil {
			return EvalActorsResponse{}, fmt.Errorf("insert eval rider user: %w", err)
		}

		offset := float64(i+1) * evalCoordOffsetStep
		lat := clamp(req.Near.Lat+offset, -90, 90)
		lng := clamp(req.Near.Lng+offset, -180, 180)

		var riderID string
		if err := tx.QueryRow(ctx, `
			INSERT INTO riders (user_id, vehicle_type, status, active_orders, capacity, last_lat, last_lng, last_seen_at)
			VALUES ($1, 'bike', 'AVAILABLE', 0, $2, $3, $4, NOW())
			RETURNING id`,
			userID, capacity, lat, lng,
		).Scan(&riderID); err != nil {
			return EvalActorsResponse{}, fmt.Errorf("insert eval rider profile: %w", err)
		}

		token, err := s.signer.Sign(userID, RoleRider)
		if err != nil {
			return EvalActorsResponse{}, fmt.Errorf("sign eval rider token: %w", err)
		}
		resp.Riders = append(resp.Riders, EvalRiderActor{
			ID:       riderID,
			Token:    token,
			Capacity: capacity,
		})
		seeds = append(seeds, riderSeed{riderID: riderID, userID: userID, lat: lat, lng: lng})
	}

	for i := 0; i < req.Restaurants; i++ {
		email := fmt.Sprintf("eval-restaurant-%s-%d@tomato.local", batchID, i)
		ownerName := fmt.Sprintf("Eval Restaurant Owner %d", i+1)
		restName := fmt.Sprintf("Eval Kitchen %s-%d", batchID[:4], i+1)

		var userID string
		if err := tx.QueryRow(ctx, `
			INSERT INTO users (email, password_hash, name, role)
			VALUES ($1, $2, $3, 'restaurant')
			RETURNING id`,
			email, passwordHash, ownerName,
		).Scan(&userID); err != nil {
			return EvalActorsResponse{}, fmt.Errorf("insert eval restaurant user: %w", err)
		}

		offset := float64(i) * evalCoordOffsetStep
		lat := clamp(req.Near.Lat+offset, -90, 90)
		lng := clamp(req.Near.Lng-offset, -180, 180)

		var restaurantID string
		if err := tx.QueryRow(ctx, `
			INSERT INTO restaurants (owner_id, name, lat, lng, is_open)
			VALUES ($1, $2, $3, $4, TRUE)
			RETURNING id`,
			userID, restName, lat, lng,
		).Scan(&restaurantID); err != nil {
			return EvalActorsResponse{}, fmt.Errorf("insert eval restaurant: %w", err)
		}

		// Seed a default available menu item so orders can be placed immediately.
		if _, err := tx.Exec(ctx, `
			INSERT INTO menu_items (restaurant_id, name, price_paise, is_available)
			VALUES ($1, $2, $3, TRUE)`,
			restaurantID, defaultEvalMenuItem, defaultEvalMenuPaise,
		); err != nil {
			return EvalActorsResponse{}, fmt.Errorf("insert eval default menu item: %w", err)
		}

		token, err := s.signer.Sign(userID, RoleRestaurant)
		if err != nil {
			return EvalActorsResponse{}, fmt.Errorf("sign eval restaurant token: %w", err)
		}
		resp.Restaurants = append(resp.Restaurants, EvalRestaurantActor{
			ID:    restaurantID,
			Token: token,
		})
	}

	for i := 0; i < req.Customers; i++ {
		email := fmt.Sprintf("eval-customer-%s-%d@tomato.local", batchID, i)
		name := fmt.Sprintf("Eval Customer %d", i+1)

		var userID string
		if err := tx.QueryRow(ctx, `
			INSERT INTO users (email, password_hash, name, role)
			VALUES ($1, $2, $3, 'customer')
			RETURNING id`,
			email, passwordHash, name,
		).Scan(&userID); err != nil {
			return EvalActorsResponse{}, fmt.Errorf("insert eval customer user: %w", err)
		}

		token, err := s.signer.Sign(userID, RoleCustomer)
		if err != nil {
			return EvalActorsResponse{}, fmt.Errorf("sign eval customer token: %w", err)
		}
		resp.Customers = append(resp.Customers, EvalCustomerActor{
			ID:    userID,
			Token: token,
		})
	}

	if err := tx.Commit(ctx); err != nil {
		return EvalActorsResponse{}, fmt.Errorf("commit eval actors tx: %w", err)
	}

	if s.riderSeeder != nil && len(seeds) > 0 {
		seedCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		for _, rs := range seeds {
			if err := s.riderSeeder.SeedActorLocation(seedCtx, rs.riderID, rs.userID, rs.lat, rs.lng); err != nil {
				slog.Warn("failed to seed eval rider into redis", "rider_id", rs.riderID, "error", err)
			}
		}
	}
	return resp, nil
}

func validateEmail(email string) error {
	at := strings.IndexByte(email, '@')
	if email == "" || at <= 0 || at == len(email)-1 || strings.ContainsAny(email, " \t\n\r") {
		return fmt.Errorf("%w: valid email is required", ErrValidation)
	}
	if !strings.Contains(email[at+1:], ".") {
		return fmt.Errorf("%w: valid email domain is required", ErrValidation)
	}
	return nil
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == pgErrUniqueViolation
}

func randomHex(numBytes int) (string, error) {
	b := make([]byte, numBytes)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func clamp(v, lo, hi float64) float64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}
