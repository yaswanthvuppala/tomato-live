package orders

import (
	"errors"
	"testing"

	"tomato-live/internal/auth"
)

func TestValidateTransitionMatrix(t *testing.T) {
	legal := []struct {
		from, to, role string
		viaEndpoint    bool
		wantCol        string
	}{
		{StatusPendingPayment, StatusPlaced, auth.RoleAdmin, true, "placed_at"},
		{StatusPendingPayment, StatusCancelled, auth.RoleCustomer, true, "cancelled_at"},
		{StatusPendingPayment, StatusCancelled, auth.RoleAdmin, true, "cancelled_at"},
		{StatusPlaced, StatusAccepted, auth.RoleRestaurant, true, "accepted_at"},
		{StatusPlaced, StatusAccepted, auth.RoleAdmin, true, "accepted_at"},
		{StatusPlaced, StatusCancelled, auth.RoleCustomer, true, "cancelled_at"},
		{StatusPlaced, StatusCancelled, auth.RoleRestaurant, true, "cancelled_at"},
		{StatusPlaced, StatusCancelled, auth.RoleAdmin, true, "cancelled_at"},
		{StatusAccepted, StatusReady, auth.RoleRestaurant, true, "ready_at"},
		{StatusAccepted, StatusCancelled, auth.RoleRestaurant, true, "cancelled_at"},
		{StatusReady, StatusAssigned, auth.RoleRider, false, "assigned_at"},
		{StatusReady, StatusCancelled, auth.RoleRestaurant, true, "cancelled_at"},
		{StatusAssigned, StatusPickedUp, auth.RoleRider, true, "picked_up_at"},
		{StatusAssigned, StatusCancelled, auth.RoleAdmin, true, "cancelled_at"},
		{StatusPickedUp, StatusDelivered, auth.RoleRider, true, "delivered_at"},
		{StatusPickedUp, StatusDelivered, auth.RoleAdmin, true, "delivered_at"},
	}

	for _, tc := range legal {
		name := tc.from + "->" + tc.to + ":" + tc.role
		t.Run("legal/"+name, func(t *testing.T) {
			col, err := ValidateTransition(tc.from, tc.to, tc.role, tc.viaEndpoint)
			if err != nil {
				t.Fatalf("expected legal transition, got err=%v", err)
			}
			if col != tc.wantCol {
				t.Fatalf("timestampCol = %q, want %q", col, tc.wantCol)
			}
		})
	}

	illegal := []struct {
		name        string
		from, to    string
		role        string
		viaEndpoint bool
		wantErr     error
	}{
		{"unknown to status", StatusPlaced, "BOGUS", auth.RoleAdmin, true, ErrInvalidStatus},
		{"unknown from status", "BOGUS", StatusPlaced, auth.RoleAdmin, true, ErrInvalidStatus},
		{"skip state pending->ready", StatusPendingPayment, StatusReady, auth.RoleAdmin, true, ErrInvalidTransition},
		{"skip state placed->delivered", StatusPlaced, StatusDelivered, auth.RoleAdmin, true, ErrInvalidTransition},
		{"same state accepted->accepted", StatusAccepted, StatusAccepted, auth.RoleRestaurant, true, ErrInvalidTransition},
		{"terminal delivered->cancelled", StatusDelivered, StatusCancelled, auth.RoleAdmin, true, ErrInvalidTransition},
		{"terminal cancelled->placed", StatusCancelled, StatusPlaced, auth.RoleAdmin, true, ErrInvalidTransition},
		{"backwards ready->accepted", StatusReady, StatusAccepted, auth.RoleRestaurant, true, ErrInvalidTransition},
		{"ready->assigned blocked on /status", StatusReady, StatusAssigned, auth.RoleAdmin, true, ErrInvalidTransition},
		{"wrong role customer accepts", StatusPlaced, StatusAccepted, auth.RoleCustomer, true, ErrForbidden},
		{"wrong role rider marks ready", StatusAccepted, StatusReady, auth.RoleRider, true, ErrForbidden},
		{"wrong role restaurant picks up", StatusAssigned, StatusPickedUp, auth.RoleRestaurant, true, ErrForbidden},
		{"wrong role customer delivers", StatusPickedUp, StatusDelivered, auth.RoleCustomer, true, ErrForbidden},
		{"wrong role customer cancels assigned", StatusAssigned, StatusCancelled, auth.RoleCustomer, true, ErrForbidden},
	}

	for _, tc := range illegal {
		t.Run("illegal/"+tc.name, func(t *testing.T) {
			_, err := ValidateTransition(tc.from, tc.to, tc.role, tc.viaEndpoint)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want errors.Is(%v)", err, tc.wantErr)
			}
		})
	}
}
