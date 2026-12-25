package dispatch

import (
	"math"

	"tomato-live/internal/tracking"
)

// BatchConfig tunes route-aware 2-order batching guardrails.
type BatchConfig struct {
	Enabled        bool
	MaxPickupKm    float64
	MaxDetourKm    float64
	MaxExtraETASec int
	BonusKm        float64
	AvgSpeedKmh    float64
}

// DefaultBatchConfig returns conservative route-compatibility defaults.
func DefaultBatchConfig() BatchConfig {
	return BatchConfig{
		Enabled:        true,
		MaxPickupKm:    1.5,
		MaxDetourKm:    2.0,
		MaxExtraETASec: 600,
		BonusKm:        0.5,
		AvgSpeedKmh:    tracking.DefaultAvgSpeedKmh,
	}
}

// RouteStop holds pickup and dropoff coordinates for one order evaluated for batching.
type RouteStop struct {
	OrderID     string
	Status      string
	RestLat     float64
	RestLng     float64
	DeliveryLat float64
	DeliveryLng float64
}

// BatchEval describes whether a candidate order can share a rider's route with an active order.
type BatchEval struct {
	Compatible     bool
	PickupDistKm   float64
	ActiveExtraKm  float64
	CandExtraKm    float64
	DetourKm       float64 // max(ActiveExtraKm, CandExtraKm)
	ExtraETASec    int
	CombinedDistKm float64
	DropoffOrder   string // "active_first" or "candidate_first"
}

// EvaluateBatch checks if a rider already assigned to active can also pick up and deliver candidate
// within strict pickup-proximity, detour-distance, and added-ETA guardrails for BOTH customers.
// Only ASSIGNED (not yet picked up) active orders qualify for batching.
func EvaluateBatch(riderLat, riderLng float64, active, candidate RouteStop, cfg BatchConfig) (BatchEval, bool) {
	if !cfg.Enabled || active.Status != "ASSIGNED" {
		return BatchEval{}, false
	}

	pickupDistKm := tracking.HaversineDistanceKm(active.RestLat, active.RestLng, candidate.RestLat, candidate.RestLng)
	if pickupDistKm > cfg.MaxPickupKm {
		return BatchEval{PickupDistKm: round3(pickupDistKm)}, false
	}

	// Standalone distances for the rider to fulfill each order individually.
	activeSoloKm := tracking.HaversineDistanceKm(riderLat, riderLng, active.RestLat, active.RestLng) +
		tracking.HaversineDistanceKm(active.RestLat, active.RestLng, active.DeliveryLat, active.DeliveryLng)
	candSoloKm := tracking.HaversineDistanceKm(riderLat, riderLng, candidate.RestLat, candidate.RestLng) +
		tracking.HaversineDistanceKm(candidate.RestLat, candidate.RestLng, candidate.DeliveryLat, candidate.DeliveryLng)

	// Pick the shorter pickup visiting sequence: rider -> activeRest -> candRest vs rider -> candRest -> activeRest.
	pickActiveFirst := tracking.HaversineDistanceKm(riderLat, riderLng, active.RestLat, active.RestLng) + pickupDistKm
	pickCandFirst := tracking.HaversineDistanceKm(riderLat, riderLng, candidate.RestLat, candidate.RestLng) + pickupDistKm

	pickupLegKm := pickActiveFirst
	lastRestLat, lastRestLng := candidate.RestLat, candidate.RestLng
	if pickCandFirst < pickActiveFirst {
		pickupLegKm = pickCandFirst
		lastRestLat, lastRestLng = active.RestLat, active.RestLng
	}

	// Compare both dropoff sequences:
	//   A: lastRest -> activeDrop -> candDrop
	//   B: lastRest -> candDrop -> activeDrop
	lastToActive := tracking.HaversineDistanceKm(lastRestLat, lastRestLng, active.DeliveryLat, active.DeliveryLng)
	lastToCand := tracking.HaversineDistanceKm(lastRestLat, lastRestLng, candidate.DeliveryLat, candidate.DeliveryLng)
	dropSpan := tracking.HaversineDistanceKm(active.DeliveryLat, active.DeliveryLng, candidate.DeliveryLat, candidate.DeliveryLng)

	activeArrA := pickupLegKm + lastToActive
	candArrA := activeArrA + dropSpan
	totalA := candArrA

	candArrB := pickupLegKm + lastToCand
	activeArrB := candArrB + dropSpan
	totalB := activeArrB

	dropoffOrder := "active_first"
	bestCombined := totalA
	bestActiveArr := activeArrA
	bestCandArr := candArrA
	if totalB < totalA || (totalB == totalA && activeArrB < activeArrA) {
		dropoffOrder = "candidate_first"
		bestCombined = totalB
		bestActiveArr = activeArrB
		bestCandArr = candArrB
	}

	activeExtraKm := bestActiveArr - activeSoloKm
	if activeExtraKm < 0 {
		activeExtraKm = 0
	}
	candExtraKm := bestCandArr - candSoloKm
	if candExtraKm < 0 {
		candExtraKm = 0
	}
	detourKm := activeExtraKm
	if candExtraKm > detourKm {
		detourKm = candExtraKm
	}
	extraETASec := tracking.ComputeETASeconds(detourKm, cfg.AvgSpeedKmh)

	eval := BatchEval{
		PickupDistKm:   round3(pickupDistKm),
		ActiveExtraKm:  round3(activeExtraKm),
		CandExtraKm:    round3(candExtraKm),
		DetourKm:       round3(detourKm),
		ExtraETASec:    extraETASec,
		CombinedDistKm: round3(bestCombined),
		DropoffOrder:   dropoffOrder,
	}
	if detourKm > cfg.MaxDetourKm || extraETASec > cfg.MaxExtraETASec {
		return eval, false
	}
	eval.Compatible = true
	return eval, true
}

func round3(v float64) float64 {
	return math.Round(v*1000) / 1000
}
