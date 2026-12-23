package tracking

import (
	"math"
	"testing"
)

func TestHaversineDistanceKm(t *testing.T) {
	if d := HaversineDistanceKm(12.9716, 77.5946, 12.9716, 77.5946); d != 0 {
		t.Fatalf("same-point distance = %v, want 0", d)
	}

	// MG Road (12.9756, 77.6066) to Indiranagar (12.9784, 77.6408) ≈ 3.72 km.
	d := HaversineDistanceKm(12.9756, 77.6066, 12.9784, 77.6408)
	if d < 3.5 || d > 4.0 {
		t.Fatalf("MG Road -> Indiranagar distance = %.3f km, want ~3.72 km", d)
	}

	// Antipodal points must not produce NaN.
	anti := HaversineDistanceKm(0, 0, 0, 180)
	if math.IsNaN(anti) || anti < 20000 || anti > 20040 {
		t.Fatalf("antipodal distance = %v, want ~20015 km", anti)
	}
}

func TestComputeETASeconds(t *testing.T) {
	if eta := ComputeETASeconds(0, 22); eta != 0 {
		t.Fatalf("zero distance ETA = %d, want 0", eta)
	}
	if eta := ComputeETASeconds(-1.5, 22); eta != 0 {
		t.Fatalf("negative distance ETA = %d, want 0", eta)
	}
	// 2.2 km at 22 km/h = 0.1 hours = 360 seconds.
	if eta := ComputeETASeconds(2.2, 22); eta != 360 {
		t.Fatalf("2.2 km @ 22 km/h ETA = %d, want 360", eta)
	}
	// Falling back to default 22 km/h when avgSpeedKmh <= 0.
	if eta := ComputeETASeconds(2.2, 0); eta != 360 {
		t.Fatalf("fallback speed ETA = %d, want 360", eta)
	}
	// Ceiling rounding: 1 km at 30 km/h = 120s; 1.001 km at 30 km/h = 121s.
	if eta := ComputeETASeconds(1.001, 30); eta != 121 {
		t.Fatalf("ceiling rounding ETA = %d, want 121", eta)
	}
}
