package dispatch

import "testing"

func TestEvaluateBatch(t *testing.T) {
	cfg := DefaultBatchConfig()

	baseActive := RouteStop{
		OrderID:     "order-a",
		Status:      "ASSIGNED",
		RestLat:     12.9716,
		RestLng:     77.5946,
		DeliveryLat: 12.9850,
		DeliveryLng: 77.6050,
	}

	t.Run("co-located same direction is compatible", func(t *testing.T) {
		cand := RouteStop{
			OrderID:     "order-b",
			Status:      "READY",
			RestLat:     12.9722, // ~70m away
			RestLng:     77.5950,
			DeliveryLat: 12.9870, // ~250m farther along same direction
			DeliveryLng: 77.6070,
		}
		eval, ok := EvaluateBatch(12.9700, 77.5930, baseActive, cand, cfg)
		if !ok || !eval.Compatible {
			t.Fatalf("expected compatible batch, got ok=%v eval=%+v", ok, eval)
		}
		if eval.ActiveExtraKm > cfg.MaxDetourKm {
			t.Errorf("ActiveExtraKm = %v exceeds max %v", eval.ActiveExtraKm, cfg.MaxDetourKm)
		}
		if eval.DropoffOrder != "active_first" {
			t.Errorf("DropoffOrder = %q, want active_first", eval.DropoffOrder)
		}
	})

	t.Run("far apart restaurants rejected", func(t *testing.T) {
		cand := RouteStop{
			OrderID:     "order-far",
			Status:      "READY",
			RestLat:     13.0050, // > 3.5 km away
			RestLng:     77.5946,
			DeliveryLat: 13.0100,
			DeliveryLng: 77.6000,
		}
		_, ok := EvaluateBatch(12.9710, 77.5940, baseActive, cand, cfg)
		if ok {
			t.Fatal("expected far-apart restaurant batch to be rejected")
		}
	})

	t.Run("opposite direction dropoff rejected", func(t *testing.T) {
		cand := RouteStop{
			OrderID:     "order-opp",
			Status:      "READY",
			RestLat:     12.9720,
			RestLng:     77.5948,
			DeliveryLat: 12.9400, // ~3.5 km south while order-a goes north-east
			DeliveryLng: 77.5700,
		}
		eval, ok := EvaluateBatch(12.9710, 77.5940, baseActive, cand, cfg)
		if ok {
			t.Fatalf("expected opposite-direction batch to be rejected, got eval=%+v", eval)
		}
	})

	t.Run("already picked up order rejected", func(t *testing.T) {
		pickedUp := baseActive
		pickedUp.Status = "PICKED_UP"
		cand := RouteStop{
			OrderID:     "order-b",
			Status:      "READY",
			RestLat:     12.9717,
			RestLng:     77.5947,
			DeliveryLat: 12.9852,
			DeliveryLng: 77.6052,
		}
		_, ok := EvaluateBatch(12.9710, 77.5940, pickedUp, cand, cfg)
		if ok {
			t.Fatal("expected PICKED_UP active order batch to be rejected")
		}
	})

	t.Run("candidate closer along route picks candidate_first", func(t *testing.T) {
		cand := RouteStop{
			OrderID:     "order-closer",
			Status:      "READY",
			RestLat:     12.9718,
			RestLng:     77.5948,
			DeliveryLat: 12.9780, // halfway directly on the way to baseActive delivery
			DeliveryLng: 77.5995,
		}
		eval, ok := EvaluateBatch(12.9710, 77.5940, baseActive, cand, cfg)
		if !ok || !eval.Compatible {
			t.Fatalf("expected compatible batch, got ok=%v eval=%+v", ok, eval)
		}
		if eval.DropoffOrder != "candidate_first" {
			t.Errorf("DropoffOrder = %q, want candidate_first", eval.DropoffOrder)
		}
	})
}
