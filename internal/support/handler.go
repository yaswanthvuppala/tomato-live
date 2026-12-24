package support

import (
	"errors"
	"log/slog"
	"net/http"

	"tomato-live/internal/auth"
	"tomato-live/internal/httputil"
)

// HandleAsk handles POST /api/support/ask (authenticated; ownership checked per order).
func (s *Service) HandleAsk(w http.ResponseWriter, r *http.Request) {
	claims, ok := auth.ClaimsFromContext(r.Context())
	if !ok {
		httputil.WriteError(w, r, http.StatusUnauthorized, "UNAUTHORIZED", "authentication required")
		return
	}

	var req AskRequest
	if err := httputil.DecodeStrictJSON(w, r, &req, 0); err != nil {
		httputil.WriteDecodeError(w, r, err)
		return
	}

	resp, err := s.Ask(r.Context(), Requester{UserID: claims.Sub, Role: claims.Role}, req)
	if err != nil {
		switch {
		case errors.Is(err, ErrValidation):
			httputil.WriteError(w, r, http.StatusBadRequest, "VALIDATION_ERROR", err.Error())
		case errors.Is(err, ErrNotFound):
			httputil.WriteError(w, r, http.StatusNotFound, "NOT_FOUND", err.Error())
		case errors.Is(err, ErrForbidden):
			httputil.WriteError(w, r, http.StatusForbidden, "FORBIDDEN", err.Error())
		default:
			slog.Error("support ask failed", "error", err, "request_id", httputil.RequestID(r.Context()))
			httputil.WriteError(w, r, http.StatusInternalServerError, "INTERNAL_ERROR", "internal server error")
		}
		return
	}

	httputil.WriteJSON(w, http.StatusOK, resp)
}
