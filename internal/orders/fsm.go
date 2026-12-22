package orders

import (
	"errors"
	"fmt"

	"tomato-live/internal/auth"
)

const (
	StatusPendingPayment = "PENDING_PAYMENT"
	StatusPlaced         = "PLACED"
	StatusAccepted       = "ACCEPTED"
	StatusReady          = "READY"
	StatusAssigned       = "ASSIGNED"
	StatusPickedUp       = "PICKED_UP"
	StatusDelivered      = "DELIVERED"
	StatusCancelled      = "CANCELLED"
)

var (
	ErrInvalidStatus     = errors.New("unknown order status")
	ErrInvalidTransition = errors.New("illegal order status transition")
	ErrForbidden         = errors.New("forbidden")
)

type transitionRule struct {
	allowedRoles map[string]bool
	timestampCol string
	viaEndpoint  bool // false when reserved for a specialized atomic flow (e.g., M4 offer accept)
}

func roleSet(roles ...string) map[string]bool {
	m := make(map[string]bool, len(roles))
	for _, r := range roles {
		m[r] = true
	}
	return m
}

// allowedTransitions is the single source of truth for the order lifecycle FSM.
// Terminal states (DELIVERED, CANCELLED) intentionally have no outgoing entries.
var allowedTransitions = map[string]map[string]transitionRule{
	StatusPendingPayment: {
		StatusPlaced: {
			allowedRoles: roleSet(auth.RoleAdmin),
			timestampCol: "placed_at",
			viaEndpoint:  true,
		},
		StatusCancelled: {
			allowedRoles: roleSet(auth.RoleCustomer, auth.RoleAdmin),
			timestampCol: "cancelled_at",
			viaEndpoint:  true,
		},
	},
	StatusPlaced: {
		StatusAccepted: {
			allowedRoles: roleSet(auth.RoleRestaurant, auth.RoleAdmin),
			timestampCol: "accepted_at",
			viaEndpoint:  true,
		},
		StatusCancelled: {
			allowedRoles: roleSet(auth.RoleCustomer, auth.RoleRestaurant, auth.RoleAdmin),
			timestampCol: "cancelled_at",
			viaEndpoint:  true,
		},
	},
	StatusAccepted: {
		StatusReady: {
			allowedRoles: roleSet(auth.RoleRestaurant, auth.RoleAdmin),
			timestampCol: "ready_at",
			viaEndpoint:  true,
		},
		StatusCancelled: {
			allowedRoles: roleSet(auth.RoleRestaurant, auth.RoleAdmin),
			timestampCol: "cancelled_at",
			viaEndpoint:  true,
		},
	},
	StatusReady: {
		// READY -> ASSIGNED is reserved strictly for M4's atomic offer-accept transaction.
		StatusAssigned: {
			allowedRoles: roleSet(auth.RoleRider, auth.RoleAdmin),
			timestampCol: "assigned_at",
			viaEndpoint:  false,
		},
		StatusCancelled: {
			allowedRoles: roleSet(auth.RoleRestaurant, auth.RoleAdmin),
			timestampCol: "cancelled_at",
			viaEndpoint:  true,
		},
	},
	StatusAssigned: {
		StatusPickedUp: {
			allowedRoles: roleSet(auth.RoleRider, auth.RoleAdmin),
			timestampCol: "picked_up_at",
			viaEndpoint:  true,
		},
		StatusCancelled: {
			allowedRoles: roleSet(auth.RoleAdmin),
			timestampCol: "cancelled_at",
			viaEndpoint:  true,
		},
	},
	StatusPickedUp: {
		StatusDelivered: {
			allowedRoles: roleSet(auth.RoleRider, auth.RoleAdmin),
			timestampCol: "delivered_at",
			viaEndpoint:  true,
		},
	},
}

// IsValidStatus reports whether status matches one of the 8 states in orders.status CHECK.
func IsValidStatus(status string) bool {
	switch status {
	case StatusPendingPayment, StatusPlaced, StatusAccepted, StatusReady,
		StatusAssigned, StatusPickedUp, StatusDelivered, StatusCancelled:
		return true
	default:
		return false
	}
}

// ValidateTransition verifies that from -> to is legal for the given role and returns
// the matching lifecycle timestamp column name on orders.
// Returns ErrInvalidStatus (400) for unknown statuses, ErrInvalidTransition (409) for
// illegal/duplicate/reserved transitions, and ErrForbidden (403) when role lacks authority.
func ValidateTransition(from, to, role string, viaStatusEndpoint bool) (string, error) {
	if !IsValidStatus(from) || !IsValidStatus(to) {
		return "", fmt.Errorf("%w: from=%q to=%q", ErrInvalidStatus, from, to)
	}

	nexts, ok := allowedTransitions[from]
	if !ok {
		return "", fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, from, to)
	}
	rule, ok := nexts[to]
	if !ok {
		return "", fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, from, to)
	}
	if viaStatusEndpoint && !rule.viaEndpoint {
		return "", fmt.Errorf("%w: %s -> %s must go through offer acceptance", ErrInvalidTransition, from, to)
	}
	if !rule.allowedRoles[role] {
		return "", fmt.Errorf("%w: role %q cannot transition %s -> %s", ErrForbidden, role, from, to)
	}
	return rule.timestampCol, nil
}
