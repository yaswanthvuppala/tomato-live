package payments

import (
	"errors"
	"io"
	"log/slog"
	"net/http"

	"tomato-live/internal/httputil"
)

// HandleWebhook handles POST /api/payments/webhook (HMAC-authenticated, no JWT).
// Reads raw body bytes FIRST before any JSON decoding so signature verification is exact.
func (s *Service) HandleWebhook(w http.ResponseWriter, r *http.Request) {
	if r.Body == nil {
		httputil.WriteError(w, r, http.StatusBadRequest, "INVALID_JSON", "empty webhook body")
		return
	}

	rawBody, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxWebhookBytes))
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			httputil.WriteError(w, r, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "webhook body exceeds maximum allowed size")
			return
		}
		httputil.WriteError(w, r, http.StatusBadRequest, "READ_ERROR", "failed to read webhook body")
		return
	}

	res, err := s.ProcessWebhook(r.Context(), rawBody, r.Header.Get("X-Signature"))
	if err != nil {
		switch {
		case errors.Is(err, ErrSignatureExpired):
			httputil.WriteError(w, r, http.StatusUnauthorized, "SIGNATURE_EXPIRED", err.Error())
		case errors.Is(err, ErrInvalidSignature):
			httputil.WriteError(w, r, http.StatusUnauthorized, "INVALID_SIGNATURE", err.Error())
		case errors.Is(err, ErrValidation):
			httputil.WriteError(w, r, http.StatusBadRequest, "VALIDATION_ERROR", err.Error())
		case errors.Is(err, ErrNotFound):
			httputil.WriteError(w, r, http.StatusNotFound, "NOT_FOUND", err.Error())
		case errors.Is(err, ErrAmountMismatch):
			httputil.WriteError(w, r, http.StatusUnprocessableEntity, "AMOUNT_MISMATCH", err.Error())
		case errors.Is(err, ErrOrderStateConflict):
			httputil.WriteError(w, r, http.StatusConflict, "ORDER_STATE_CONFLICT", err.Error())
		default:
			slog.Error("webhook processing failed", "error", err, "request_id", httputil.RequestID(r.Context()))
			httputil.WriteError(w, r, http.StatusInternalServerError, "INTERNAL_ERROR", "internal server error")
		}
		return
	}

	httputil.WriteJSON(w, http.StatusOK, res)
}
