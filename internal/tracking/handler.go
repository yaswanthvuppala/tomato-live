package tracking

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"tomato-live/internal/auth"
	"tomato-live/internal/httputil"
)

const sseKeepaliveInterval = 15 * time.Second

// HandleTrackOrder handles GET /api/orders/{id}/track as a Server-Sent Events (SSE) stream.
func (s *Service) HandleTrackOrder(w http.ResponseWriter, r *http.Request) {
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

	flusher, ok := w.(http.Flusher)
	if !ok {
		httputil.WriteError(w, r, http.StatusInternalServerError, "STREAMING_UNSUPPORTED", "streaming unsupported by response writer")
		return
	}

	// Subscribe BEFORE loading snapshot so no event published mid-read is dropped.
	pubsub, err := s.Subscribe(r.Context(), orderID)
	if err != nil {
		slog.Error("failed to subscribe tracking channel", "order_id", orderID, "error", err, "request_id", httputil.RequestID(r.Context()))
		httputil.WriteError(w, r, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to open tracking stream")
		return
	}
	defer func() { _ = pubsub.Close() }()

	// Authorize and build snapshot BEFORE setting text/event-stream headers so 403/404 return JSON cleanly.
	snapshot, err := s.AuthorizeAndSnapshot(r.Context(), claims.Sub, claims.Role, orderID)
	if err != nil {
		switch {
		case errors.Is(err, ErrNotFound):
			httputil.WriteError(w, r, http.StatusNotFound, "NOT_FOUND", err.Error())
		case errors.Is(err, ErrForbidden):
			httputil.WriteError(w, r, http.StatusForbidden, "FORBIDDEN", err.Error())
		default:
			slog.Error("tracking snapshot failed", "order_id", orderID, "error", err, "request_id", httputil.RequestID(r.Context()))
			httputil.WriteError(w, r, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to load tracking snapshot")
		}
		return
	}

	snapshotJSON, err := json.Marshal(snapshot)
	if err != nil {
		httputil.WriteError(w, r, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to encode tracking snapshot")
		return
	}

	// Disable the global server WriteTimeout for this long-lived SSE connection.
	// Works through loggingMiddleware because statusRecorder implements Unwrap().
	if err := http.NewResponseController(w).SetWriteDeadline(time.Time{}); err != nil && !errors.Is(err, errors.ErrUnsupported) {
		slog.Warn("failed to clear SSE write deadline", "order_id", orderID, "error", err)
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	if _, err := fmt.Fprintf(w, "event: snapshot\ndata: %s\n\n", snapshotJSON); err != nil {
		return
	}
	flusher.Flush()

	ch := pubsub.Channel()
	ticker := time.NewTicker(sseKeepaliveInterval)
	defer ticker.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			if _, err := fmt.Fprintf(w, "event: update\ndata: %s\n\n", msg.Payload); err != nil {
				return
			}
			flusher.Flush()
		case <-ticker.C:
			if _, err := fmt.Fprint(w, ": keepalive\n\n"); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}
