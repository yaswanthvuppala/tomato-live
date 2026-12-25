package dispatch

import (
	"testing"
	"time"
)

func TestComputeSurgeTiers(t *testing.T) {
	base := 5 * time.Second
	tests := []struct {
		name       string
		demand     int
		supply     int
		wantRatio  float64
		wantMult   float64
		wantRadius float64
		wantRetry  time.Duration
	}{
		{"normal balanced", 4, 4, 1.0, 1.0, 3.0, 5 * time.Second},
		{"normal surplus", 2, 10, 0.2, 1.0, 3.0, 5 * time.Second},
		{"elevated 1.25x", 3, 2, 1.5, 1.25, 3.0, 5 * time.Second},
		{"high 1.5x", 5, 2, 2.5, 1.5, 5.0, 3 * time.Second},
		{"critical 2.0x", 7, 2, 3.5, 2.0, 7.0, 2 * time.Second},
		{"zero supply guarded", 4, 0, 4.0, 2.0, 7.0, 2 * time.Second},
		{"zero demand zero supply", 0, 0, 0.0, 1.0, 3.0, 5 * time.Second},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := ComputeSurge(tc.demand, tc.supply, base)
			if got.Ratio != tc.wantRatio {
				t.Errorf("Ratio = %v, want %v", got.Ratio, tc.wantRatio)
			}
			if got.Multiplier != tc.wantMult {
				t.Errorf("Multiplier = %v, want %v", got.Multiplier, tc.wantMult)
			}
			if got.EffectiveStartRadiusKm != tc.wantRadius {
				t.Errorf("EffectiveStartRadiusKm = %v, want %v", got.EffectiveStartRadiusKm, tc.wantRadius)
			}
			if got.EffectiveRetryBackoff != tc.wantRetry {
				t.Errorf("EffectiveRetryBackoff = %v, want %v", got.EffectiveRetryBackoff, tc.wantRetry)
			}
		})
	}
}

func TestScoreCandidate(t *testing.T) {
	detour := 0.2

	// At normal surge (1.0x), a tightly aligned batch rider (dist=1.0, detour=0.2, bonus=0.5 -> 0.7)
	// beats a slightly farther idle rider (dist=1.2).
	batchedNormal := ScoreCandidate(1.0, 1, 1.0, &detour, 0.5)
	idleNormal := ScoreCandidate(1.2, 0, 1.0, nil, 0.5)
	if !(batchedNormal < idleNormal) {
		t.Errorf("expected tight batch (%v) < idle (%v) at 1.0x surge", batchedNormal, idleNormal)
	}

	// At critical surge (2.0x), load penalty (+1.0) shifts preference to the idle rider
	// so work spreads across available riders.
	batchedSurge := ScoreCandidate(1.0, 1, 2.0, &detour, 0.5)
	idleSurge := ScoreCandidate(1.2, 0, 2.0, nil, 0.5)
	if !(idleSurge < batchedSurge) {
		t.Errorf("expected idle (%v) < batched (%v) at 2.0x surge", idleSurge, batchedSurge)
	}
}

func TestZoneKeyDeterministic(t *testing.T) {
	z1 := ZoneKey(12.9716, 77.5946)
	z2 := ZoneKey(12.9799, 77.5999)
	z3 := ZoneKey(13.0200, 77.5946)
	if z1 != z2 {
		t.Errorf("expected same cell for close coords: %q vs %q", z1, z2)
	}
	if z1 == z3 {
		t.Errorf("expected different cell for distant coords: %q vs %q", z1, z3)
	}
}
