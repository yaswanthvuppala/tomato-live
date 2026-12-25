package dispatch

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"tomato-live/internal/riders"
)

const (
	// ZoneCellDeg divides the city into ~2.2 km latitude grid cells without requiring PostGIS.
	ZoneCellDeg = 0.02
)

// SurgeSnapshot describes supply/demand conditions around a zone or restaurant.
type SurgeSnapshot struct {
	Zone                   string        `json:"zone"`
	DemandReadyOrders      int           `json:"demand_ready_orders"`
	SupplyAvailableRiders  int           `json:"supply_available_riders"`
	Ratio                  float64       `json:"ratio"`
	Multiplier             float64       `json:"multiplier"`
	EffectiveStartRadiusKm float64       `json:"effective_start_radius_km"`
	EffectiveRetryBackoff  time.Duration `json:"effective_retry_backoff_ns"`
	EffectiveRetrySec      int           `json:"effective_retry_seconds"`
}

// ZoneKey maps WGS-84 coordinates into a deterministic ~2.2 km grid cell identifier.
func ZoneKey(lat, lng float64) string {
	return fmt.Sprintf("%d:%d", int(math.Floor(lat/ZoneCellDeg)), int(math.Floor(lng/ZoneCellDeg)))
}

// ComputeSurge converts ready-order demand and live rider supply into a deterministic
// surge multiplier, starting search radius, and retry backoff.
func ComputeSurge(demand, supply int, baseRetry time.Duration) SurgeSnapshot {
	if demand < 0 {
		demand = 0
	}
	if supply < 0 {
		supply = 0
	}
	if baseRetry <= 0 {
		baseRetry = 5 * time.Second
	}

	denom := supply
	if denom == 0 {
		denom = 1
	}
	ratio := float64(demand) / float64(denom)

	mult := 1.0
	startRadius := 3.0
	retry := baseRetry

	switch {
	case ratio > 3.0:
		mult = 2.0
		startRadius = 7.0
		retry = minDuration(baseRetry, 2*time.Second)
	case ratio > 2.0:
		mult = 1.5
		startRadius = 5.0
		retry = minDuration(baseRetry, 3*time.Second)
	case ratio > 1.0:
		mult = 1.25
		startRadius = 3.0
	}

	return SurgeSnapshot{
		DemandReadyOrders:      demand,
		SupplyAvailableRiders:  supply,
		Ratio:                  math.Round(ratio*100) / 100,
		Multiplier:             mult,
		EffectiveStartRadiusKm: startRadius,
		EffectiveRetryBackoff:  retry,
		EffectiveRetrySec:      int(math.Ceil(retry.Seconds())),
	}
}

// ScoreCandidate ranks an eligible rider (lower score is better).
// Idle riders score strictly on distanceKm. Partially loaded riders carrying 1 compatible
// order include detourKm minus batchBonusKm plus a surge-sensitive load penalty so spikes
// spread work across free riders unless a batch has minimal detour.
func ScoreCandidate(distanceKm float64, activeOrders int, surgeMultiplier float64, detourKm *float64, batchBonusKm float64) float64 {
	if activeOrders <= 0 {
		return distanceKm
	}
	if surgeMultiplier < 1.0 {
		surgeMultiplier = 1.0
	}

	loadPenalty := 0.0
	switch {
	case surgeMultiplier >= 1.5:
		loadPenalty = 1.0 * float64(activeOrders)
	case surgeMultiplier > 1.0:
		loadPenalty = 0.5 * float64(activeOrders)
	}

	if detourKm != nil {
		return distanceKm + *detourKm - batchBonusKm + loadPenalty
	}
	return distanceKm + float64(activeOrders)*surgeMultiplier
}

// ComputeZoneSurge measures READY unassigned order demand and live AVAILABLE rider supply
// within radiusKm of (lat, lng).
func ComputeZoneSurge(ctx context.Context, pool *pgxpool.Pool, locations riders.LocationStore, lat, lng, radiusKm float64, baseRetry time.Duration) (SurgeSnapshot, error) {
	if radiusKm <= 0 {
		radiusKm = 3.0
	}

	dLat := radiusKm / 111.0
	cosLat := math.Cos(lat * math.Pi / 180.0)
	kmPerDegLng := 111.0 * math.Abs(cosLat)
	if kmPerDegLng < 10.0 {
		kmPerDegLng = 10.0
	}
	dLng := radiusKm / kmPerDegLng

	var demand int
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM orders o
		JOIN restaurants rest ON rest.id = o.restaurant_id
		WHERE o.status = 'READY'
		  AND o.rider_id IS NULL
		  AND rest.lat BETWEEN $1 AND $2
		  AND rest.lng BETWEEN $3 AND $4`,
		lat-dLat, lat+dLat, lng-dLng, lng+dLng,
	).Scan(&demand); err != nil {
		return SurgeSnapshot{}, fmt.Errorf("count ready demand in zone: %w", err)
	}

	supply := 0
	if locations != nil {
		nearby, err := locations.NearbyAvailable(ctx, lat, lng, radiusKm, nil)
		if err != nil {
			return SurgeSnapshot{}, fmt.Errorf("list nearby riders for surge: %w", err)
		}
		if len(nearby) > 0 {
			ids := make([]string, len(nearby))
			for i, nr := range nearby {
				ids[i] = nr.RiderID
			}
			if err := pool.QueryRow(ctx, `
				SELECT COUNT(*)
				FROM riders
				WHERE id = ANY($1::uuid[])
				  AND status = 'AVAILABLE'
				  AND active_orders < capacity`,
				ids,
			).Scan(&supply); err != nil {
				return SurgeSnapshot{}, fmt.Errorf("count available riders in zone: %w", err)
			}
		}
	}

	snap := ComputeSurge(demand, supply, baseRetry)
	snap.Zone = ZoneKey(lat, lng)
	return snap, nil
}

func minDuration(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}
