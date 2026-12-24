package support

import (
	"math"
	"time"
)

const (
	ReasonPaymentDelay          = "PAYMENT_DELAY"
	ReasonRestaurantAcceptDelay = "RESTAURANT_ACCEPT_DELAY"
	ReasonKitchenDelay          = "KITCHEN_DELAY"
	ReasonNoRiderAvailable      = "NO_RIDER_AVAILABLE"
	ReasonPickupDelay           = "PICKUP_DELAY"
	ReasonTrafficSlowdown       = "TRAFFIC_SLOWDOWN"
	ReasonOnTime                = "ON_TIME"
)

// DelayThresholds defines per-stage latency limits (seconds) for deterministic delay classification.
type DelayThresholds struct {
	PaymentDelaySec          int
	RestaurantAcceptDelaySec int
	KitchenDelaySec          int
	NoRiderAvailableSec      int
	PickupDelaySec           int
	TrafficSlowdownSec       int
}

// DefaultDelayThresholds returns city-scale SLA thresholds for single-city food delivery.
func DefaultDelayThresholds() DelayThresholds {
	return DelayThresholds{
		PaymentDelaySec:          300,  // 5 min
		RestaurantAcceptDelaySec: 180,  // 3 min
		KitchenDelaySec:          900,  // 15 min
		NoRiderAvailableSec:      180,  // 3 min
		PickupDelaySec:           600,  // 10 min
		TrafficSlowdownSec:       1200, // 20 min
	}
}

// OrderSnapshot holds the durable order timestamps and status consumed by ClassifyDelay.
type OrderSnapshot struct {
	ID          string
	Status      string
	CreatedAt   time.Time
	PlacedAt    *time.Time
	AcceptedAt  *time.Time
	ReadyAt     *time.Time
	AssignedAt  *time.Time
	PickedUpAt  *time.Time
	DeliveredAt *time.Time
	CancelledAt *time.Time
}

// HistoryRecord represents one row from order_status_history.
type HistoryRecord struct {
	FromStatus *string   `json:"from_status"`
	ToStatus   string    `json:"to_status"`
	ActorRole  string    `json:"actor_role"`
	Reason     *string   `json:"reason,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
}

// OfferRecord represents one row from dispatch_offers.
type OfferRecord struct {
	OfferID       string     `json:"offer_id"`
	RiderID       string     `json:"rider_id"`
	AttemptNumber int        `json:"attempt_number"`
	Status        string     `json:"status"`
	OfferedAt     time.Time  `json:"offered_at"`
	ExpiresAt     time.Time  `json:"expires_at"`
	RespondedAt   *time.Time `json:"responded_at,omitempty"`
}

// DelayClassification is the deterministic bottleneck analysis returned by ClassifyDelay.
type DelayClassification struct {
	PrimaryReason     string         `json:"primary_reason"`
	StageDurationsSec map[string]int `json:"stage_durations_sec"`
	OfferAttempts     int            `json:"offer_attempts"`
	ExpiredOffers     int            `json:"expired_offers"`
}

// ClassifyDelay deterministically computes stage durations from milestone timestamps
// and identifies the dominant bottleneck against configurable thresholds.
func ClassifyDelay(order OrderSnapshot, history []HistoryRecord, offers []OfferRecord, now time.Time, thresholds DelayThresholds) DelayClassification {
	def := DefaultDelayThresholds()
	if thresholds.PaymentDelaySec <= 0 {
		thresholds.PaymentDelaySec = def.PaymentDelaySec
	}
	if thresholds.RestaurantAcceptDelaySec <= 0 {
		thresholds.RestaurantAcceptDelaySec = def.RestaurantAcceptDelaySec
	}
	if thresholds.KitchenDelaySec <= 0 {
		thresholds.KitchenDelaySec = def.KitchenDelaySec
	}
	if thresholds.NoRiderAvailableSec <= 0 {
		thresholds.NoRiderAvailableSec = def.NoRiderAvailableSec
	}
	if thresholds.PickupDelaySec <= 0 {
		thresholds.PickupDelaySec = def.PickupDelaySec
	}
	if thresholds.TrafficSlowdownSec <= 0 {
		thresholds.TrafficSlowdownSec = def.TrafficSlowdownSec
	}

	_ = history // available for future rule refinements; primary timing comes from authoritative order timestamps

	stages := make(map[string]int)
	endRef := now
	if order.CancelledAt != nil && order.Status == "CANCELLED" {
		endRef = *order.CancelledAt
	}

	// Stage 1: payment (created_at -> placed_at, or open wait in PENDING_PAYMENT)
	if order.PlacedAt != nil {
		stages["payment"] = diffSec(order.CreatedAt, *order.PlacedAt)
	} else if order.Status == "PENDING_PAYMENT" || order.Status == "CANCELLED" {
		stages["payment"] = diffSec(order.CreatedAt, endRef)
	}

	// Stage 2: restaurant_accept (placed_at -> accepted_at, or open wait in PLACED).
	// When M6 payment.succeeded moves PENDING_PAYMENT -> ACCEPTED directly, placed_at == accepted_at (0s).
	if order.PlacedAt != nil {
		if order.AcceptedAt != nil {
			stages["restaurant_accept"] = diffSec(*order.PlacedAt, *order.AcceptedAt)
		} else if order.Status == "PLACED" {
			stages["restaurant_accept"] = diffSec(*order.PlacedAt, endRef)
		}
	}

	// Stage 3: kitchen (accepted_at -> ready_at, or open wait in ACCEPTED)
	if order.AcceptedAt != nil {
		if order.ReadyAt != nil {
			stages["kitchen"] = diffSec(*order.AcceptedAt, *order.ReadyAt)
		} else if order.Status == "ACCEPTED" {
			stages["kitchen"] = diffSec(*order.AcceptedAt, endRef)
		}
	}

	// Stage 4: dispatch_wait (ready_at -> assigned_at, or open wait in READY)
	if order.ReadyAt != nil {
		if order.AssignedAt != nil {
			stages["dispatch_wait"] = diffSec(*order.ReadyAt, *order.AssignedAt)
		} else if order.Status == "READY" {
			stages["dispatch_wait"] = diffSec(*order.ReadyAt, endRef)
		}
	}

	// Stage 5: pickup (assigned_at -> picked_up_at, or open wait in ASSIGNED)
	if order.AssignedAt != nil {
		if order.PickedUpAt != nil {
			stages["pickup"] = diffSec(*order.AssignedAt, *order.PickedUpAt)
		} else if order.Status == "ASSIGNED" {
			stages["pickup"] = diffSec(*order.AssignedAt, endRef)
		}
	}

	// Stage 6: transit (picked_up_at -> delivered_at, or open wait in PICKED_UP)
	if order.PickedUpAt != nil {
		if order.DeliveredAt != nil {
			stages["transit"] = diffSec(*order.PickedUpAt, *order.DeliveredAt)
		} else if order.Status == "PICKED_UP" {
			stages["transit"] = diffSec(*order.PickedUpAt, endRef)
		}
	}

	offerAttempts := len(offers)
	expiredOffers := 0
	for _, off := range offers {
		if off.Status == "EXPIRED" {
			expiredOffers++
		}
	}

	type candidate struct {
		reason string
		ratio  float64
	}
	candidates := []candidate{
		{ReasonPaymentDelay, breachRatio(stages, "payment", thresholds.PaymentDelaySec)},
		{ReasonRestaurantAcceptDelay, breachRatio(stages, "restaurant_accept", thresholds.RestaurantAcceptDelaySec)},
		{ReasonKitchenDelay, breachRatio(stages, "kitchen", thresholds.KitchenDelaySec)},
		{ReasonNoRiderAvailable, breachRatio(stages, "dispatch_wait", thresholds.NoRiderAvailableSec)},
		{ReasonPickupDelay, breachRatio(stages, "pickup", thresholds.PickupDelaySec)},
		{ReasonTrafficSlowdown, breachRatio(stages, "transit", thresholds.TrafficSlowdownSec)},
	}

	bestReason := ReasonOnTime
	bestRatio := 1.0 // strictly > 1.0 means threshold exceeded
	for _, c := range candidates {
		if c.ratio > bestRatio {
			bestRatio = c.ratio
			bestReason = c.reason
		}
	}

	// If no stage strictly exceeded its duration threshold yet, still flag NO_RIDER_AVAILABLE
	// when an order is currently stuck in READY with expired offers already piled up.
	if bestReason == ReasonOnTime && order.Status == "READY" && expiredOffers > 0 {
		bestReason = ReasonNoRiderAvailable
	}

	return DelayClassification{
		PrimaryReason:     bestReason,
		StageDurationsSec: stages,
		OfferAttempts:     offerAttempts,
		ExpiredOffers:     expiredOffers,
	}
}

func diffSec(start, end time.Time) int {
	if end.Before(start) {
		return 0
	}
	return int(math.Floor(end.Sub(start).Seconds()))
}

func breachRatio(stages map[string]int, key string, threshold int) float64 {
	dur, ok := stages[key]
	if !ok || threshold <= 0 || dur <= threshold {
		return 0
	}
	return float64(dur) / float64(threshold)
}
