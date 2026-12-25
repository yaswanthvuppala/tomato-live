package riders

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"tomato-live/internal/auth"
)

const (
	StatusOffline   = "OFFLINE"
	StatusAvailable = "AVAILABLE"
	StatusBusy      = "BUSY"

	DefaultSnapshotSyncInterval = 60 * time.Second
	DefaultStaleCheckInterval   = 15 * time.Second
)

var (
	ErrValidation = errors.New("validation error")
	ErrNotFound   = errors.New("rider not found")
	ErrForbidden  = errors.New("forbidden")
	ErrConflict   = errors.New("conflict")
)

// Rider represents durable rider state in PostgreSQL.
type Rider struct {
	ID           string     `json:"id"`
	UserID       string     `json:"user_id"`
	VehicleType  string     `json:"vehicle_type"`
	Status       string     `json:"status"`
	ActiveOrders int        `json:"active_orders"`
	Capacity     int        `json:"capacity"`
	LastLat      *float64   `json:"last_lat"`
	LastLng      *float64   `json:"last_lng"`
	LastSeenAt   *time.Time `json:"last_seen_at"`
	UpdatedAt    time.Time  `json:"updated_at"`
}

type posSnapshot struct {
	lat    float64
	lng    float64
	seenAt time.Time
}

// TrackingPublisher fans out live rider location pings to M5 Redis Pub/Sub channels.
type TrackingPublisher interface {
	PublishRiderLocation(ctx context.Context, riderID string, lat, lng float64, updatedAt time.Time) error
}

// Service implements M3 rider status management, high-frequency Redis GPS ingestion,
// and periodic coarse snapshot flushing to PostgreSQL.
type Service struct {
	pool        *pgxpool.Pool
	store       LocationStore
	trackingPub TrackingPublisher

	mu       sync.Mutex
	dirtyPos map[string]posSnapshot
	now      func() time.Time
}

// NewService constructs a riders Service backed by Postgres and a Redis LocationStore.
func NewService(pool *pgxpool.Pool, store LocationStore) *Service {
	return &Service{
		pool:     pool,
		store:    store,
		dirtyPos: make(map[string]posSnapshot),
		now:      time.Now,
	}
}

// SetTrackingPublisher attaches the M5 live tracking fan-out publisher called after each ping.
func (s *Service) SetTrackingPublisher(pub TrackingPublisher) {
	s.trackingPub = pub
}

// IsValidStatus reports whether status matches riders.status CHECK.
func IsValidStatus(status string) bool {
	switch status {
	case StatusOffline, StatusAvailable, StatusBusy:
		return true
	default:
		return false
	}
}

// UpdateStatus toggles a rider's shift status (OFFLINE / AVAILABLE / BUSY) in PostgreSQL.
// When transitioning to OFFLINE, the rider is removed from Redis riders:geo and heartbeat/position keys are deleted.
func (s *Service) UpdateStatus(ctx context.Context, actorID, role, riderID, rawStatus string) (Rider, error) {
	newStatus := strings.ToUpper(strings.TrimSpace(rawStatus))
	if !IsValidStatus(newStatus) {
		return Rider{}, fmt.Errorf("%w: status must be OFFLINE, AVAILABLE, or BUSY", ErrValidation)
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Rider{}, fmt.Errorf("begin rider status tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var userID string
	var activeOrders, capacity int
	err = tx.QueryRow(ctx, `
		SELECT user_id, active_orders, capacity
		FROM riders
		WHERE id = $1
		FOR UPDATE`,
		riderID,
	).Scan(&userID, &activeOrders, &capacity)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Rider{}, ErrNotFound
		}
		return Rider{}, fmt.Errorf("lock rider for status update: %w", err)
	}

	if role != auth.RoleAdmin && userID != actorID {
		return Rider{}, fmt.Errorf("%w: rider does not belong to caller", ErrForbidden)
	}
	if newStatus == StatusAvailable && activeOrders >= capacity {
		return Rider{}, fmt.Errorf("%w: rider is at full capacity (%d/%d)", ErrConflict, activeOrders, capacity)
	}

	var r Rider
	err = tx.QueryRow(ctx, `
		UPDATE riders
		SET status = $1, updated_at = NOW()
		WHERE id = $2
		RETURNING id, user_id, vehicle_type, status, active_orders, capacity, last_lat, last_lng, last_seen_at, updated_at`,
		newStatus, riderID,
	).Scan(
		&r.ID, &r.UserID, &r.VehicleType, &r.Status, &r.ActiveOrders, &r.Capacity,
		&r.LastLat, &r.LastLng, &r.LastSeenAt, &r.UpdatedAt,
	)
	if err != nil {
		return Rider{}, fmt.Errorf("update rider status: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return Rider{}, fmt.Errorf("commit rider status tx: %w", err)
	}

	if s.store != nil {
		if err := s.store.CacheOwner(ctx, riderID, userID); err != nil {
			slog.Warn("failed to cache rider owner", "rider_id", riderID, "error", err)
		}
		if newStatus == StatusOffline {
			if err := s.store.SetOffline(ctx, riderID); err != nil {
				return Rider{}, fmt.Errorf("remove offline rider from redis: %w", err)
			}
			s.mu.Lock()
			delete(s.dirtyPos, riderID)
			s.mu.Unlock()
		}
	}

	return r, nil
}

// UpdateLocation validates GPS telemetry and writes exclusively to Redis (never Postgres on every 5s ping).
// Rider ownership is resolved via Redis cache (rider:owner:<id>) with a DB fallback only on cache miss.
func (s *Service) UpdateLocation(ctx context.Context, actorID, role, riderID string, ping LocationPing) error {
	if err := validatePing(ping); err != nil {
		return err
	}
	if s.store == nil {
		return errors.New("location store not configured")
	}

	ownerID, err := s.resolveOwner(ctx, riderID)
	if err != nil {
		return err
	}
	if ownerID != actorID {
		return fmt.Errorf("%w: rider does not belong to caller", ErrForbidden)
	}

	now := s.now().UTC()
	if err := s.store.SaveLocation(ctx, riderID, ping, now); err != nil {
		return err
	}

	// Stage latest coordinate in memory for the optional 60s batched Postgres snapshot sync.
	s.mu.Lock()
	s.dirtyPos[riderID] = posSnapshot{lat: ping.Lat, lng: ping.Lng, seenAt: now}
	s.mu.Unlock()

	// Publish live position + ETA to any active ASSIGNED/PICKED_UP orders watching SSE.
	if s.trackingPub != nil {
		pubCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := s.trackingPub.PublishRiderLocation(pubCtx, riderID, ping.Lat, ping.Lng, now); err != nil {
			slog.Warn("failed to publish rider location update", "rider_id", riderID, "error", err)
		}
		cancel()
	}
	return nil
}

// SeedActorLocation implements auth.RiderSeeder so freshly created eval riders are
// immediately discoverable in Redis GEOSEARCH and have cached ownership.
func (s *Service) SeedActorLocation(ctx context.Context, riderID, userID string, lat, lng float64) error {
	if s.store == nil {
		return nil
	}
	if err := s.store.CacheOwner(ctx, riderID, userID); err != nil {
		return err
	}
	return s.store.SaveLocation(ctx, riderID, LocationPing{Lat: lat, Lng: lng}, s.now().UTC())
}

// AddActiveOrder delegates to the underlying LocationStore (used by dispatch after commit).
func (s *Service) AddActiveOrder(ctx context.Context, riderID, orderID string) error {
	if s.store == nil {
		return nil
	}
	return s.store.AddActiveOrder(ctx, riderID, orderID)
}

// RemoveActiveOrder delegates to the underlying LocationStore (used by orders after commit).
func (s *Service) RemoveActiveOrder(ctx context.Context, riderID, orderID string) error {
	if s.store == nil {
		return nil
	}
	return s.store.RemoveActiveOrder(ctx, riderID, orderID)
}

// StartSnapshotSync periodically flushes dirty rider coordinates from memory to Postgres
// (e.g. every 60s) so high-frequency 5s pings produce at most 1 Postgres write/min per rider.
func (s *Service) StartSnapshotSync(ctx context.Context, interval time.Duration) {
	if s.pool == nil {
		return
	}
	if interval <= 0 {
		interval = DefaultSnapshotSyncInterval
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			flushCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			s.FlushSnapshotsOnce(flushCtx)
			cancel()
			return
		case <-ticker.C:
			s.FlushSnapshotsOnce(ctx)
		}
	}
}

// FlushSnapshotsOnce swaps the in-memory dirty map and persists coarse snapshots to Postgres.
func (s *Service) FlushSnapshotsOnce(ctx context.Context) int {
	if s.pool == nil {
		return 0
	}

	s.mu.Lock()
	if len(s.dirtyPos) == 0 {
		s.mu.Unlock()
		return 0
	}
	batch := s.dirtyPos
	s.dirtyPos = make(map[string]posSnapshot)
	s.mu.Unlock()

	flushed := 0
	for riderID, snap := range batch {
		_, err := s.pool.Exec(ctx, `
			UPDATE riders
			SET last_lat = $1, last_lng = $2, last_seen_at = $3, updated_at = NOW()
			WHERE id = $4 AND (last_seen_at IS NULL OR last_seen_at <= $3)`,
			snap.lat, snap.lng, snap.seenAt, riderID,
		)
		if err != nil {
			slog.Warn("snapshot sync failed for rider", "rider_id", riderID, "error", err)
			continue
		}
		flushed++
	}
	return flushed
}

// StartStaleRiderReaper periodically marks idle AVAILABLE riders silent for staleAfter
// (in both Postgres last_seen_at and Redis heartbeat TTL) as OFFLINE.
func (s *Service) StartStaleRiderReaper(ctx context.Context, interval, staleAfter time.Duration) {
	if s.pool == nil || s.store == nil {
		return
	}
	if interval <= 0 {
		interval = DefaultStaleCheckInterval
	}
	if staleAfter <= 0 {
		staleAfter = AliveTTL
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := s.MarkStaleOfflineOnce(ctx, staleAfter); err != nil && ctx.Err() == nil {
				slog.Warn("stale rider reaper sweep failed", "error", err)
			}
		}
	}
}

// MarkStaleOfflineOnce flips idle AVAILABLE riders to OFFLINE only when BOTH Postgres
// last_seen_at is older than staleAfter AND Redis rider:alive:<id> is missing.
// Checking Redis prevents false offlines when a rider pinged recently before the 60s snapshot sync flushed.
func (s *Service) MarkStaleOfflineOnce(ctx context.Context, staleAfter time.Duration) (int, error) {
	if s.pool == nil || s.store == nil {
		return 0, nil
	}
	if staleAfter <= 0 {
		staleAfter = AliveTTL
	}
	cutoff := s.now().UTC().Add(-staleAfter)

	rows, err := s.pool.Query(ctx, `
		SELECT id
		FROM riders
		WHERE status = 'AVAILABLE'
		  AND active_orders = 0
		  AND (last_seen_at IS NULL OR last_seen_at < $1)
		LIMIT 500`,
		cutoff,
	)
	if err != nil {
		return 0, fmt.Errorf("query stale riders: %w", err)
	}
	var candidates []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return 0, fmt.Errorf("scan stale rider: %w", err)
		}
		candidates = append(candidates, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("iterate stale riders: %w", err)
	}
	if len(candidates) == 0 {
		return 0, nil
	}

	alive, err := s.store.HasAliveKeys(ctx, candidates)
	if err != nil {
		return 0, fmt.Errorf("check redis heartbeats for stale riders: %w", err)
	}

	staleIDs := make([]string, 0, len(candidates))
	for _, id := range candidates {
		if !alive[id] {
			staleIDs = append(staleIDs, id)
		}
	}
	if len(staleIDs) == 0 {
		return 0, nil
	}

	updatedRows, err := s.pool.Query(ctx, `
		UPDATE riders
		SET status = 'OFFLINE', updated_at = NOW()
		WHERE id = ANY($1::uuid[])
		  AND status = 'AVAILABLE'
		  AND active_orders = 0
		  AND (last_seen_at IS NULL OR last_seen_at < $2)
		RETURNING id`,
		staleIDs, cutoff,
	)
	if err != nil {
		return 0, fmt.Errorf("mark stale riders offline: %w", err)
	}
	var flipped []string
	for updatedRows.Next() {
		var id string
		if err := updatedRows.Scan(&id); err != nil {
			updatedRows.Close()
			return 0, fmt.Errorf("scan offline rider id: %w", err)
		}
		flipped = append(flipped, id)
	}
	updatedRows.Close()
	if err := updatedRows.Err(); err != nil {
		return 0, fmt.Errorf("iterate offline riders: %w", err)
	}

	for _, id := range flipped {
		if err := s.store.SetOffline(ctx, id); err != nil {
			slog.Warn("failed to evict stale rider from redis", "rider_id", id, "error", err)
		}
	}
	if len(flipped) > 0 {
		slog.Info("marked silent riders offline", "count", len(flipped), "stale_after", staleAfter)
	}
	return len(flipped), nil
}

func (s *Service) resolveOwner(ctx context.Context, riderID string) (string, error) {
	if ownerID, hit, err := s.store.GetCachedOwner(ctx, riderID); err == nil && hit {
		return ownerID, nil
	} else if err != nil {
		slog.Warn("redis owner cache lookup failed, falling back to postgres", "rider_id", riderID, "error", err)
	}

	if s.pool == nil {
		return "", ErrNotFound
	}
	var ownerID string
	err := s.pool.QueryRow(ctx, `SELECT user_id FROM riders WHERE id = $1`, riderID).Scan(&ownerID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", ErrNotFound
		}
		return "", fmt.Errorf("query rider owner: %w", err)
	}

	if err := s.store.CacheOwner(ctx, riderID, ownerID); err != nil {
		slog.Warn("failed to populate rider owner cache", "rider_id", riderID, "error", err)
	}
	return ownerID, nil
}

func validatePing(p LocationPing) error {
	if !isFinite(p.Lat) || !isFinite(p.Lng) || p.Lat < -90 || p.Lat > 90 || p.Lng < -180 || p.Lng > 180 {
		return fmt.Errorf("%w: lat must be in [-90, 90] and lng in [-180, 180]", ErrValidation)
	}
	if p.Heading != nil && (!isFinite(*p.Heading) || *p.Heading < 0 || *p.Heading > 360) {
		return fmt.Errorf("%w: heading must be in [0, 360]", ErrValidation)
	}
	if p.SpeedMPS != nil && (!isFinite(*p.SpeedMPS) || *p.SpeedMPS < 0) {
		return fmt.Errorf("%w: speed_mps must be >= 0", ErrValidation)
	}
	return nil
}

func isFinite(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0)
}
