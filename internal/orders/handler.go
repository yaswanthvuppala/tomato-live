package orders

import (
	"errors"
	"log/slog"
	"net/http"

	"tomato-live/internal/auth"
	"tomato-live/internal/httputil"
)

// HandleListRestaurants handles GET /api/restaurants.
func (s *Service) HandleListRestaurants(w http.ResponseWriter, r *http.Request) {
	restaurants, err := s.ListRestaurants(r.Context())
	if err != nil {
		slog.Error("list restaurants failed", "error", err, "request_id", httputil.RequestID(r.Context()))
		httputil.WriteError(w, r, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to list restaurants")
		return
	}
	httputil.WriteJSON(w, http.StatusOK, map[string]any{"restaurants": restaurants})
}

// HandleListMenu handles GET /api/restaurants/{id}/menu.
func (s *Service) HandleListMenu(w http.ResponseWriter, r *http.Request) {
	restaurantID, err := httputil.ParseUUIDParam(r, "id")
	if err != nil {
		httputil.WriteError(w, r, http.StatusBadRequest, "INVALID_ID", err.Error())
		return
	}

	items, err := s.ListMenu(r.Context(), restaurantID)
	if err != nil {
		s.writeDomainError(w, r, err, "list menu failed")
		return
	}
	httputil.WriteJSON(w, http.StatusOK, map[string]any{"items": items})
}

// HandleCreateRestaurant handles POST /api/restaurants.
func (s *Service) HandleCreateRestaurant(w http.ResponseWriter, r *http.Request) {
	claims, ok := auth.ClaimsFromContext(r.Context())
	if !ok {
		httputil.WriteError(w, r, http.StatusUnauthorized, "UNAUTHORIZED", "authentication required")
		return
	}

	var req CreateRestaurantRequest
	if err := httputil.DecodeStrictJSON(w, r, &req, 0); err != nil {
		httputil.WriteDecodeError(w, r, err)
		return
	}

	rest, err := s.CreateRestaurant(r.Context(), claims.Sub, claims.Role, req)
	if err != nil {
		s.writeDomainError(w, r, err, "create restaurant failed")
		return
	}
	httputil.WriteJSON(w, http.StatusCreated, rest)
}

// HandleCreateMenuItem handles POST /api/restaurants/{id}/menu.
func (s *Service) HandleCreateMenuItem(w http.ResponseWriter, r *http.Request) {
	claims, ok := auth.ClaimsFromContext(r.Context())
	if !ok {
		httputil.WriteError(w, r, http.StatusUnauthorized, "UNAUTHORIZED", "authentication required")
		return
	}

	restaurantID, err := httputil.ParseUUIDParam(r, "id")
	if err != nil {
		httputil.WriteError(w, r, http.StatusBadRequest, "INVALID_ID", err.Error())
		return
	}

	var req CreateMenuItemRequest
	if err := httputil.DecodeStrictJSON(w, r, &req, 0); err != nil {
		httputil.WriteDecodeError(w, r, err)
		return
	}

	item, err := s.CreateMenuItem(r.Context(), claims.Sub, claims.Role, restaurantID, req)
	if err != nil {
		s.writeDomainError(w, r, err, "create menu item failed")
		return
	}
	httputil.WriteJSON(w, http.StatusCreated, item)
}

// HandleCreateOrder handles POST /api/orders (requires Idempotency-Key header).
func (s *Service) HandleCreateOrder(w http.ResponseWriter, r *http.Request) {
	claims, ok := auth.ClaimsFromContext(r.Context())
	if !ok {
		httputil.WriteError(w, r, http.StatusUnauthorized, "UNAUTHORIZED", "authentication required")
		return
	}

	idempotencyKey := r.Header.Get("Idempotency-Key")
	var req CreateOrderRequest
	if err := httputil.DecodeStrictJSON(w, r, &req, 0); err != nil {
		httputil.WriteDecodeError(w, r, err)
		return
	}

	res, err := s.CreateOrder(r.Context(), claims.Sub, idempotencyKey, req)
	if err != nil {
		s.writeDomainError(w, r, err, "create order failed")
		return
	}

	if res.Replayed {
		w.Header().Set("X-Idempotent-Replay", "true")
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(res.StatusCode)
	if _, err := w.Write(res.RawJSON); err != nil {
		slog.Debug("failed to write create order response", "error", err)
	}
}

// HandleTransitionStatus handles POST /api/orders/{id}/status.
func (s *Service) HandleTransitionStatus(w http.ResponseWriter, r *http.Request) {
	claims, ok := auth.ClaimsFromContext(r.Context())
	if !ok {
		httputil.WriteError(w, r, http.StatusUnauthorized, "UNAUTHORIZED", "authentication required")
		return
	}

	orderID, err := httputil.ParseUUIDParam(r, "id")
	if err != nil {
		httputil.WriteError(w, r, http.StatusBadRequest, "INVALID_ID", err.Error())
		return
	}

	var req TransitionStatusRequest
	if err := httputil.DecodeStrictJSON(w, r, &req, 0); err != nil {
		httputil.WriteDecodeError(w, r, err)
		return
	}

	order, err := s.TransitionOrderStatus(r.Context(), claims.Sub, claims.Role, orderID, req)
	if err != nil {
		s.writeDomainError(w, r, err, "transition order status failed")
		return
	}
	httputil.WriteJSON(w, http.StatusOK, order)
}

// HandleGetOrder handles GET /api/orders/{id}.
func (s *Service) HandleGetOrder(w http.ResponseWriter, r *http.Request) {
	claims, ok := auth.ClaimsFromContext(r.Context())
	if !ok {
		httputil.WriteError(w, r, http.StatusUnauthorized, "UNAUTHORIZED", "authentication required")
		return
	}

	orderID, err := httputil.ParseUUIDParam(r, "id")
	if err != nil {
		httputil.WriteError(w, r, http.StatusBadRequest, "INVALID_ID", err.Error())
		return
	}

	order, err := s.GetOrder(r.Context(), claims.Sub, claims.Role, orderID)
	if err != nil {
		s.writeDomainError(w, r, err, "get order failed")
		return
	}
	httputil.WriteJSON(w, http.StatusOK, order)
}

// HandleGetOrderHistory handles GET /api/orders/{id}/history.
func (s *Service) HandleGetOrderHistory(w http.ResponseWriter, r *http.Request) {
	claims, ok := auth.ClaimsFromContext(r.Context())
	if !ok {
		httputil.WriteError(w, r, http.StatusUnauthorized, "UNAUTHORIZED", "authentication required")
		return
	}

	orderID, err := httputil.ParseUUIDParam(r, "id")
	if err != nil {
		httputil.WriteError(w, r, http.StatusBadRequest, "INVALID_ID", err.Error())
		return
	}

	history, err := s.GetOrderHistory(r.Context(), claims.Sub, claims.Role, orderID)
	if err != nil {
		s.writeDomainError(w, r, err, "get order history failed")
		return
	}
	httputil.WriteJSON(w, http.StatusOK, map[string]any{"history": history})
}

func (s *Service) writeDomainError(w http.ResponseWriter, r *http.Request, err error, logMsg string) {
	switch {
	case errors.Is(err, ErrIdempotencyKeyReused):
		httputil.WriteError(w, r, http.StatusUnprocessableEntity, "IDEMPOTENCY_KEY_REUSED", err.Error())
	case errors.Is(err, ErrValidation), errors.Is(err, ErrInvalidStatus):
		httputil.WriteError(w, r, http.StatusBadRequest, "VALIDATION_ERROR", err.Error())
	case errors.Is(err, ErrForbidden):
		httputil.WriteError(w, r, http.StatusForbidden, "FORBIDDEN", err.Error())
	case errors.Is(err, ErrNotFound):
		httputil.WriteError(w, r, http.StatusNotFound, "NOT_FOUND", err.Error())
	case errors.Is(err, ErrPaymentRequired):
		httputil.WriteError(w, r, http.StatusConflict, "PAYMENT_REQUIRED", err.Error())
	case errors.Is(err, ErrInvalidTransition), errors.Is(err, ErrConflict):
		httputil.WriteError(w, r, http.StatusConflict, "CONFLICT", err.Error())
	default:
		slog.Error(logMsg, "error", err, "request_id", httputil.RequestID(r.Context()))
		httputil.WriteError(w, r, http.StatusInternalServerError, "INTERNAL_ERROR", "internal server error")
	}
}
