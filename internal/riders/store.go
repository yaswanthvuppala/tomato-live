package riders

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	GeoKey        = "riders:geo"
	AliveTTL      = 60 * time.Second
	PosTTL        = 120 * time.Second
	OwnerCacheTTL = 10 * time.Minute
)

// AliveKey returns the Redis heartbeat TTL key for a rider.
func AliveKey(riderID string) string {
	return "rider:alive:" + riderID
}

// PosKey returns the Redis position hash key for a rider.
func PosKey(riderID string) string {
	return "rider:pos:" + riderID
}

// ActiveOrdersKey returns the Redis set key tracking a rider's active order IDs (used by M5 tracking).
func ActiveOrdersKey(riderID string) string {
	return "rider:active_orders:" + riderID
}

// OwnerKey returns the Redis ownership cache key mapping rider_id -> user_id.
func OwnerKey(riderID string) string {
	return "rider:owner:" + riderID
}

// LocationPing is the GPS telemetry payload sent every ~5 seconds by a rider.
type LocationPing struct {
	Lat      float64  `json:"lat"`
	Lng      float64  `json:"lng"`
	Heading  *float64 `json:"heading,omitempty"`
	SpeedMPS *float64 `json:"speed_mps,omitempty"`
}

// NearbyRider is a live rider returned by GEOSEARCH + heartbeat filtering.
type NearbyRider struct {
	RiderID    string
	Lat        float64
	Lng        float64
	DistanceKm float64
}

// LocationStore abstracts ephemeral rider presence, geospatial indexing, and ownership caching in Redis.
type LocationStore interface {
	SaveLocation(ctx context.Context, riderID string, ping LocationPing, now time.Time) error
	SetOffline(ctx context.Context, riderID string) error
	HasAliveKeys(ctx context.Context, riderIDs []string) (map[string]bool, error)
	NearbyAvailable(ctx context.Context, lat, lng, radiusKm float64, excludeIDs []string) ([]NearbyRider, error)
	AddActiveOrder(ctx context.Context, riderID, orderID string) error
	RemoveActiveOrder(ctx context.Context, riderID, orderID string) error
	CacheOwner(ctx context.Context, riderID, userID string) error
	GetCachedOwner(ctx context.Context, riderID string) (string, bool, error)
}

// RedisLocationStore implements LocationStore using go-redis pipelines and GEOSEARCH.
type RedisLocationStore struct {
	rdb *redis.Client
}

// NewRedisLocationStore constructs a Redis-backed LocationStore.
func NewRedisLocationStore(rdb *redis.Client) *RedisLocationStore {
	return &RedisLocationStore{rdb: rdb}
}

// SaveLocation pipelines GEOADD, heartbeat SET EX 60, and position HSET + EXPIRE 120 in one round-trip.
// Note: Redis GEOADD always expects longitude first, latitude second.
func (s *RedisLocationStore) SaveLocation(ctx context.Context, riderID string, ping LocationPing, now time.Time) error {
	fields := []any{
		"lat", strconv.FormatFloat(ping.Lat, 'f', 6, 64),
		"lng", strconv.FormatFloat(ping.Lng, 'f', 6, 64),
		"updated_at", now.UTC().Unix(),
	}
	if ping.Heading != nil {
		fields = append(fields, "heading", strconv.FormatFloat(*ping.Heading, 'f', 2, 64))
	}
	if ping.SpeedMPS != nil {
		fields = append(fields, "speed_mps", strconv.FormatFloat(*ping.SpeedMPS, 'f', 2, 64))
	}

	pipe := s.rdb.Pipeline()
	pipe.GeoAdd(ctx, GeoKey, &redis.GeoLocation{
		Name:      riderID,
		Longitude: ping.Lng,
		Latitude:  ping.Lat,
	})
	pipe.Set(ctx, AliveKey(riderID), "1", AliveTTL)
	pipe.HSet(ctx, PosKey(riderID), fields...)
	pipe.Expire(ctx, PosKey(riderID), PosTTL)

	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("redis save location pipeline: %w", err)
	}
	return nil
}

// SetOffline removes a rider from the live geo index and deletes heartbeat and position keys.
func (s *RedisLocationStore) SetOffline(ctx context.Context, riderID string) error {
	pipe := s.rdb.Pipeline()
	pipe.ZRem(ctx, GeoKey, riderID)
	pipe.Del(ctx, AliveKey(riderID))
	pipe.Del(ctx, PosKey(riderID))

	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("redis set offline pipeline: %w", err)
	}
	return nil
}

// HasAliveKeys checks which riders currently have an active rider:alive:<id> TTL key via a single MGET.
func (s *RedisLocationStore) HasAliveKeys(ctx context.Context, riderIDs []string) (map[string]bool, error) {
	alive := make(map[string]bool, len(riderIDs))
	if len(riderIDs) == 0 {
		return alive, nil
	}
	keys := make([]string, len(riderIDs))
	for i, id := range riderIDs {
		keys[i] = AliveKey(id)
	}
	vals, err := s.rdb.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, fmt.Errorf("redis mget alive keys: %w", err)
	}
	for i, id := range riderIDs {
		if i < len(vals) && vals[i] != nil {
			alive[id] = true
		}
	}
	return alive, nil
}

// NearbyAvailable runs GEOSEARCH sorted ascending by distance, excludes specified rider IDs,
// and filters out any rider whose rider:alive:<id> TTL key has expired via a single MGET.
func (s *RedisLocationStore) NearbyAvailable(ctx context.Context, lat, lng, radiusKm float64, excludeIDs []string) ([]NearbyRider, error) {
	locations, err := s.rdb.GeoSearchLocation(ctx, GeoKey, &redis.GeoSearchLocationQuery{
		Longitude:  lng,
		Latitude:   lat,
		Radius:     radiusKm,
		RadiusUnit: "km",
		Sort:       "ASC",
		WithCoord:  true,
		WithDist:   true,
	}).Result()
	if err != nil {
		return nil, fmt.Errorf("redis geosearch: %w", err)
	}
	if len(locations) == 0 {
		return nil, nil
	}

	excluded := make(map[string]struct{}, len(excludeIDs))
	for _, id := range excludeIDs {
		excluded[id] = struct{}{}
	}

	candidates := make([]redis.GeoLocation, 0, len(locations))
	aliveKeys := make([]string, 0, len(locations))
	for _, loc := range locations {
		if _, skip := excluded[loc.Name]; skip {
			continue
		}
		candidates = append(candidates, loc)
		aliveKeys = append(aliveKeys, AliveKey(loc.Name))
	}
	if len(candidates) == 0 {
		return nil, nil
	}

	// Single O(N) MGET round-trip avoids N sequential EXISTS calls.
	aliveVals, err := s.rdb.MGet(ctx, aliveKeys...).Result()
	if err != nil {
		return nil, fmt.Errorf("redis mget alive keys: %w", err)
	}

	result := make([]NearbyRider, 0, len(candidates))
	for i, loc := range candidates {
		if i >= len(aliveVals) || aliveVals[i] == nil {
			continue
		}
		result = append(result, NearbyRider{
			RiderID:    loc.Name,
			Lat:        loc.Latitude,
			Lng:        loc.Longitude,
			DistanceKm: loc.Dist,
		})
	}
	return result, nil
}

// AddActiveOrder records an active order_id in the rider's Redis set for M5 tracking fan-out
// and clears the idle warm sentinel so tracking immediately sees the new assignment.
func (s *RedisLocationStore) AddActiveOrder(ctx context.Context, riderID, orderID string) error {
	pipe := s.rdb.Pipeline()
	pipe.SAdd(ctx, ActiveOrdersKey(riderID), orderID)
	pipe.Del(ctx, "rider:active_orders_warm:"+riderID)
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("redis sadd active order: %w", err)
	}
	return nil
}

// RemoveActiveOrder removes a completed/cancelled order_id from the rider's Redis set
// and clears the idle warm sentinel.
func (s *RedisLocationStore) RemoveActiveOrder(ctx context.Context, riderID, orderID string) error {
	pipe := s.rdb.Pipeline()
	pipe.SRem(ctx, ActiveOrdersKey(riderID), orderID)
	pipe.Del(ctx, "rider:active_orders_warm:"+riderID)
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("redis srem active order: %w", err)
	}
	return nil
}

// CacheOwner caches rider_id -> user_id in Redis so 5s GPS pings avoid querying Postgres.
func (s *RedisLocationStore) CacheOwner(ctx context.Context, riderID, userID string) error {
	if err := s.rdb.Set(ctx, OwnerKey(riderID), userID, OwnerCacheTTL).Err(); err != nil {
		return fmt.Errorf("redis cache rider owner: %w", err)
	}
	return nil
}

// GetCachedOwner retrieves a cached rider owner user_id from Redis.
func (s *RedisLocationStore) GetCachedOwner(ctx context.Context, riderID string) (string, bool, error) {
	ownerID, err := s.rdb.Get(ctx, OwnerKey(riderID)).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return "", false, nil
		}
		return "", false, fmt.Errorf("redis get rider owner: %w", err)
	}
	return ownerID, true, nil
}
