package riders

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"
)

type fakeLocationStore struct {
	owners      map[string]string
	savedCount  int
	lastPing    LocationPing
	offlineIDs  []string
	activeAdded map[string][]string
}

func newFakeLocationStore() *fakeLocationStore {
	return &fakeLocationStore{
		owners:      make(map[string]string),
		activeAdded: make(map[string][]string),
	}
}

func (f *fakeLocationStore) SaveLocation(ctx context.Context, riderID string, ping LocationPing, now time.Time) error {
	f.savedCount++
	f.lastPing = ping
	return nil
}

func (f *fakeLocationStore) SetOffline(ctx context.Context, riderID string) error {
	f.offlineIDs = append(f.offlineIDs, riderID)
	return nil
}

func (f *fakeLocationStore) HasAliveKeys(ctx context.Context, riderIDs []string) (map[string]bool, error) {
	return map[string]bool{}, nil
}

func (f *fakeLocationStore) NearbyAvailable(ctx context.Context, lat, lng, radiusKm float64, excludeIDs []string) ([]NearbyRider, error) {
	return nil, nil
}

func (f *fakeLocationStore) AddActiveOrder(ctx context.Context, riderID, orderID string) error {
	f.activeAdded[riderID] = append(f.activeAdded[riderID], orderID)
	return nil
}

func (f *fakeLocationStore) RemoveActiveOrder(ctx context.Context, riderID, orderID string) error {
	return nil
}

func (f *fakeLocationStore) CacheOwner(ctx context.Context, riderID, userID string) error {
	f.owners[riderID] = userID
	return nil
}

func (f *fakeLocationStore) GetCachedOwner(ctx context.Context, riderID string) (string, bool, error) {
	id, ok := f.owners[riderID]
	return id, ok, nil
}

func floatPtr(v float64) *float64 { return &v }

func TestValidatePing(t *testing.T) {
	tests := []struct {
		name    string
		ping    LocationPing
		wantErr bool
	}{
		{"valid basic", LocationPing{Lat: 12.9716, Lng: 77.5946}, false},
		{"valid with heading and speed", LocationPing{Lat: -90, Lng: 180, Heading: floatPtr(360), SpeedMPS: floatPtr(12.5)}, false},
		{"lat too high", LocationPing{Lat: 90.1, Lng: 77}, true},
		{"lat too low", LocationPing{Lat: -91, Lng: 77}, true},
		{"lng too high", LocationPing{Lat: 12, Lng: 180.1}, true},
		{"lng too low", LocationPing{Lat: 12, Lng: -181}, true},
		{"lat NaN", LocationPing{Lat: math.NaN(), Lng: 77}, true},
		{"lng Inf", LocationPing{Lat: 12, Lng: math.Inf(1)}, true},
		{"heading negative", LocationPing{Lat: 12, Lng: 77, Heading: floatPtr(-1)}, true},
		{"heading > 360", LocationPing{Lat: 12, Lng: 77, Heading: floatPtr(361)}, true},
		{"negative speed", LocationPing{Lat: 12, Lng: 77, SpeedMPS: floatPtr(-0.5)}, true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := validatePing(tc.ping)
			if tc.wantErr && !errors.Is(err, ErrValidation) {
				t.Fatalf("err = %v, want ErrValidation", err)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestUpdateLocationUsesOwnerCacheAndStagesSnapshot(t *testing.T) {
	store := newFakeLocationStore()
	store.owners["rider-1"] = "user-1"

	svc := NewService(nil, store)
	heading := 90.0
	speed := 8.5

	// Wrong owner -> 403 without needing Postgres.
	if err := svc.UpdateLocation(context.Background(), "other-user", "rider", "rider-1", LocationPing{Lat: 12.97, Lng: 77.59}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("wrong owner err = %v, want ErrForbidden", err)
	}
	if store.savedCount != 0 {
		t.Fatalf("expected 0 saves on forbidden caller, got %d", store.savedCount)
	}

	// Correct owner -> saves to Redis store and stages dirty snapshot.
	if err := svc.UpdateLocation(context.Background(), "user-1", "rider", "rider-1", LocationPing{
		Lat: 12.97, Lng: 77.59, Heading: &heading, SpeedMPS: &speed,
	}); err != nil {
		t.Fatalf("UpdateLocation failed: %v", err)
	}
	if store.savedCount != 1 {
		t.Fatalf("savedCount = %d, want 1", store.savedCount)
	}
	svc.mu.Lock()
	snap, ok := svc.dirtyPos["rider-1"]
	svc.mu.Unlock()
	if !ok || snap.lat != 12.97 || snap.lng != 77.59 {
		t.Fatalf("unexpected dirtyPos snapshot: ok=%v snap=%+v", ok, snap)
	}
}

func TestIsValidStatus(t *testing.T) {
	for _, s := range []string{StatusOffline, StatusAvailable, StatusBusy} {
		if !IsValidStatus(s) {
			t.Errorf("expected %q to be valid", s)
		}
	}
	for _, s := range []string{"", "IDLE", "ONLINE", "available"} {
		if IsValidStatus(s) {
			t.Errorf("expected %q to be invalid", s)
		}
	}
}
