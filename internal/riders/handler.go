package riders

import (
	"errors"
	"log/slog"
	"net/http"

	"tomato-live/internal/auth"
	"tomato-live/internal/httputil"
)

type updateStatusRequest struct {
	Status string `json:"status"`
}

// HandleUpdateStatus handles PATCH /api/riders/{id}/status.
func (s *Service) HandleUpdateStatus(w http.ResponseWriter, r *http.Request) {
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

	var req updateStatusRequest
	if err := httputil.DecodeStrictJSON(w, r, &req, 0); err != nil {
		httputil.WriteDecodeError(w, r, err)
		return
	}

	rider, err := s.UpdateStatus(r.Context(), claims.Sub, claims.Role, riderID, req.Status)
	if err != nil {
		s.writeDomainError(w, r, err, "update rider status failed")
		return
	}
	httputil.WriteJSON(w, http.StatusOK, rider)
}

// HandleUpdateLocation handles POST /api/riders/{id}/location (5s GPS ping ingested into Redis).
func (s *Service) HandleUpdateLocation(w http.ResponseWriter, r *http.Request) {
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

	var ping LocationPing
	if err := httputil.DecodeStrictJSON(w, r, &ping, 0); err != nil {
		httputil.WriteDecodeError(w, r, err)
		return
	}

	if err := s.UpdateLocation(r.Context(), claims.Sub, claims.Role, riderID, ping); err != nil {
		s.writeDomainError(w, r, err, "update rider location failed")
		return
	}
	httputil.WriteJSON(w, http.StatusOK, map[string]any{"status": "ok", "rider_id": riderID})
}

func (s *Service) writeDomainError(w http.ResponseWriter, r *http.Request, err error, logMsg string) {
	switch {
	case errors.Is(err, ErrValidation):
		httputil.WriteError(w, r, http.StatusBadRequest, "VALIDATION_ERROR", err.Error())
	case errors.Is(err, ErrForbidden):
		httputil.WriteError(w, r, http.StatusForbidden, "FORBIDDEN", err.Error())
	case errors.Is(err, ErrNotFound):
		httputil.WriteError(w, r, http.StatusNotFound, "NOT_FOUND", err.Error())
	case errors.Is(err, ErrConflict):
		httputil.WriteError(w, r, http.StatusConflict, "CONFLICT", err.Error())
	default:
		slog.Error(logMsg, "error", err, "request_id", httputil.RequestID(r.Context()))
		httputil.WriteError(w, r, http.StatusInternalServerError, "INTERNAL_ERROR", "internal server error")
	}
}
