package dispatch

import (
	"errors"
	"log/slog"
	"net/http"

	"tomato-live/internal/auth"
	"tomato-live/internal/httputil"
)

// HandleListOffers handles GET /api/riders/{id}/offers.
func (s *Service) HandleListOffers(w http.ResponseWriter, r *http.Request) {
	claims, ok := auth.ClaimsFromContext(r.Context())
	if !ok {
		httputil.WriteError(w, r, http.StatusUnauthorized, "UNAUTHORIZED", "authentication required")
		return
	}

	riderID, err := httputil.ParseUUIDParam(r, "id")
	if err != nil {
		httputil.WriteError(w, r, http.StatusBadRequest, "INVALID_ID", err.Error())
		return
	}

	offers, err := s.ListRiderOffers(r.Context(), claims.Sub, claims.Role, riderID)
	if err != nil {
		s.writeDomainError(w, r, err, "list rider offers failed")
		return
	}
	httputil.WriteJSON(w, http.StatusOK, map[string]any{"offers": offers})
}

// HandleRejectOffer handles POST /api/riders/{id}/offers/{offerId}/reject.
func (s *Service) HandleRejectOffer(w http.ResponseWriter, r *http.Request) {
	claims, ok := auth.ClaimsFromContext(r.Context())
	if !ok {
		httputil.WriteError(w, r, http.StatusUnauthorized, "UNAUTHORIZED", "authentication required")
		return
	}

	riderID, err := httputil.ParseUUIDParam(r, "id")
	if err != nil {
		httputil.WriteError(w, r, http.StatusBadRequest, "INVALID_ID", err.Error())
		return
	}
	offerID, err := httputil.ParseUUIDParam(r, "offerId")
	if err != nil {
		httputil.WriteError(w, r, http.StatusBadRequest, "INVALID_ID", err.Error())
		return
	}

	orderID, err := s.RejectOffer(r.Context(), claims.Sub, riderID, offerID)
	if err != nil {
		s.writeDomainError(w, r, err, "reject offer failed")
		return
	}
	httputil.WriteJSON(w, http.StatusOK, map[string]any{
		"offer_id": offerID,
		"order_id": orderID,
		"status":   "REJECTED",
	})
}

// HandleAcceptOffer handles POST /api/riders/{id}/offers/{offerId}/accept.
func (s *Service) HandleAcceptOffer(w http.ResponseWriter, r *http.Request) {
	claims, ok := auth.ClaimsFromContext(r.Context())
	if !ok {
		httputil.WriteError(w, r, http.StatusUnauthorized, "UNAUTHORIZED", "authentication required")
		return
	}

	riderID, err := httputil.ParseUUIDParam(r, "id")
	if err != nil {
		httputil.WriteError(w, r, http.StatusBadRequest, "INVALID_ID", err.Error())
		return
	}
	offerID, err := httputil.ParseUUIDParam(r, "offerId")
	if err != nil {
		httputil.WriteError(w, r, http.StatusBadRequest, "INVALID_ID", err.Error())
		return
	}

	res, err := s.AcceptOffer(r.Context(), claims.Sub, riderID, offerID)
	if err != nil {
		s.writeDomainError(w, r, err, "accept offer failed")
		return
	}
	httputil.WriteJSON(w, http.StatusOK, res)
}

func (s *Service) writeDomainError(w http.ResponseWriter, r *http.Request, err error, logMsg string) {
	switch {
	case errors.Is(err, ErrNotFound):
		httputil.WriteError(w, r, http.StatusNotFound, "NOT_FOUND", err.Error())
	case errors.Is(err, ErrForbidden):
		httputil.WriteError(w, r, http.StatusForbidden, "FORBIDDEN", err.Error())
	case errors.Is(err, ErrOfferExpiredOrClaimed):
		httputil.WriteError(w, r, http.StatusConflict, "OFFER_EXPIRED_OR_CLAIMED", err.Error())
	case errors.Is(err, ErrOrderAlreadyAssigned):
		httputil.WriteError(w, r, http.StatusConflict, "ORDER_ALREADY_ASSIGNED", err.Error())
	case errors.Is(err, ErrRiderUnavailableFull):
		httputil.WriteError(w, r, http.StatusConflict, "RIDER_UNAVAILABLE_OR_FULL", err.Error())
	default:
		slog.Error(logMsg, "error", err, "request_id", httputil.RequestID(r.Context()))
		httputil.WriteError(w, r, http.StatusInternalServerError, "INTERNAL_ERROR", "internal server error")
	}
}
