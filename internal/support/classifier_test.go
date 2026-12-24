package support

import (
	"strings"
	"testing"
	"time"
)

func ptrTime(t time.Time) *time.Time { return &t }

func TestClassifyDelay(t *testing.T) {
	base := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	th := DefaultDelayThresholds()

	tests := []struct {
		name         string
		order        OrderSnapshot
		offers       []OfferRecord
		now          time.Time
		wantReason   string
		wantAttempts int
		wantExpired  int
	}{
		{
			name: "on time full lifecycle with M6 direct ACCEPTED",
			order: OrderSnapshot{
				ID:          "o1",
				Status:      "DELIVERED",
				CreatedAt:   base,
				PlacedAt:    ptrTime(base.Add(30 * time.Second)),
				AcceptedAt:  ptrTime(base.Add(30 * time.Second)), // M6 sets placed_at == accepted_at
				ReadyAt:     ptrTime(base.Add(5 * time.Minute)),
				AssignedAt:  ptrTime(base.Add(6 * time.Minute)),
				PickedUpAt:  ptrTime(base.Add(10 * time.Minute)),
				DeliveredAt: ptrTime(base.Add(22 * time.Minute)),
			},
			offers:       []OfferRecord{{Status: "ACCEPTED"}},
			now:          base.Add(25 * time.Minute),
			wantReason:   ReasonOnTime,
			wantAttempts: 1,
			wantExpired:  0,
		},
		{
			name: "payment delay open PENDING_PAYMENT",
			order: OrderSnapshot{
				ID:        "o2",
				Status:    "PENDING_PAYMENT",
				CreatedAt: base,
			},
			now:        base.Add(10 * time.Minute),
			wantReason: ReasonPaymentDelay,
		},
		{
			name: "restaurant accept delay",
			order: OrderSnapshot{
				ID:         "o3",
				Status:     "PLACED",
				CreatedAt:  base,
				PlacedAt:   ptrTime(base.Add(10 * time.Second)),
			},
			now:        base.Add(6 * time.Minute),
			wantReason: ReasonRestaurantAcceptDelay,
		},
		{
			name: "kitchen delay dominates",
			order: OrderSnapshot{
				ID:         "o4",
				Status:     "ACCEPTED",
				CreatedAt:  base,
				PlacedAt:   ptrTime(base.Add(10 * time.Second)),
				AcceptedAt: ptrTime(base.Add(20 * time.Second)),
			},
			now:        base.Add(30 * time.Minute),
			wantReason: ReasonKitchenDelay,
		},
		{
			name: "no rider available with expired offers even before 3 min wait",
			order: OrderSnapshot{
				ID:         "o5",
				Status:     "READY",
				CreatedAt:  base,
				PlacedAt:   ptrTime(base.Add(10 * time.Second)),
				AcceptedAt: ptrTime(base.Add(10 * time.Second)),
				ReadyAt:    ptrTime(base.Add(5 * time.Minute)),
			},
			offers: []OfferRecord{
				{Status: "EXPIRED"},
				{Status: "EXPIRED"},
				{Status: "PENDING"},
			},
			now:          base.Add(6 * time.Minute),
			wantReason:   ReasonNoRiderAvailable,
			wantAttempts: 3,
			wantExpired:  2,
		},
		{
			name: "pickup delay",
			order: OrderSnapshot{
				ID:         "o6",
				Status:     "ASSIGNED",
				CreatedAt:  base,
				PlacedAt:   ptrTime(base.Add(10 * time.Second)),
				AcceptedAt: ptrTime(base.Add(10 * time.Second)),
				ReadyAt:    ptrTime(base.Add(5 * time.Minute)),
				AssignedAt: ptrTime(base.Add(6 * time.Minute)),
			},
			now:        base.Add(25 * time.Minute),
			wantReason: ReasonPickupDelay,
		},
		{
			name: "traffic slowdown in transit",
			order: OrderSnapshot{
				ID:         "o7",
				Status:     "PICKED_UP",
				CreatedAt:  base,
				PlacedAt:   ptrTime(base.Add(10 * time.Second)),
				AcceptedAt: ptrTime(base.Add(10 * time.Second)),
				ReadyAt:    ptrTime(base.Add(5 * time.Minute)),
				AssignedAt: ptrTime(base.Add(6 * time.Minute)),
				PickedUpAt: ptrTime(base.Add(10 * time.Minute)),
			},
			now:        base.Add(45 * time.Minute),
			wantReason: ReasonTrafficSlowdown,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := ClassifyDelay(tc.order, nil, tc.offers, tc.now, th)
			if got.PrimaryReason != tc.wantReason {
				t.Fatalf("PrimaryReason = %q, want %q (stages=%v)", got.PrimaryReason, tc.wantReason, got.StageDurationsSec)
			}
			if got.OfferAttempts != tc.wantAttempts || got.ExpiredOffers != tc.wantExpired {
				t.Fatalf("offers = (attempts=%d, expired=%d), want (%d, %d)",
					got.OfferAttempts, got.ExpiredOffers, tc.wantAttempts, tc.wantExpired)
			}
		})
	}
}

func TestBuildFallbackAnswerGrounded(t *testing.T) {
	dist := 1.25
	eta := 205
	facts := GroundedFacts{
		Order: OrderStatusToolOutput{
			OrderID:       "ord-123",
			Status:        "ASSIGNED",
			PaymentStatus: "SUCCEEDED",
			TotalPaise:    59800,
		},
		RiderLocation: RiderLocationToolOutput{
			Assigned:   true,
			DistanceKm: &dist,
			ETASeconds: &eta,
		},
	}
	delay := DelayClassification{
		PrimaryReason:     ReasonPickupDelay,
		StageDurationsSec: map[string]int{"pickup": 720},
		OfferAttempts:     2,
		ExpiredOffers:     1,
	}

	ans := buildFallbackAnswer(facts, delay)
	for _, want := range []string{"ord-123", "ASSIGNED", "SUCCEEDED", "598.00 INR", "PICKUP_DELAY", "720s", "1.250 km", "205 seconds"} {
		if !strings.Contains(ans, want) {
			t.Errorf("fallback answer missing %q: %s", want, ans)
		}
	}
}
