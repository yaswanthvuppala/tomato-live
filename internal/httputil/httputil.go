package httputil

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
)

const DefaultMaxBodyBytes int64 = 1 << 20 // 1 MiB

type contextKey int

const requestIDKey contextKey = iota

var (
	ErrPayloadTooLarge = errors.New("request body exceeds maximum allowed size")
	ErrEmptyBody       = errors.New("request body is empty")
	ErrInvalidJSON     = errors.New("invalid JSON payload")
	ErrInvalidUUID     = errors.New("invalid UUID format")
)

// ErrorResponse is the standardized API error envelope.
type ErrorResponse struct {
	Error ErrorBody `json:"error"`
}

// ErrorBody carries machine-readable code, human-readable message, and correlation ID.
type ErrorBody struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	RequestID string `json:"request_id"`
}

// WithRequestID stores the correlation request ID in ctx using an unexported key.
func WithRequestID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, requestIDKey, id)
}

// RequestID extracts the correlation request ID from ctx, returning "" if absent.
func RequestID(ctx context.Context) string {
	id, _ := ctx.Value(requestIDKey).(string)
	return id
}

// WriteJSON marshals payload before writing status and headers so serialization
// failures cannot send a partial 2xx response.
func WriteJSON(w http.ResponseWriter, status int, payload any) {
	data, err := json.Marshal(payload)
	if err != nil {
		slog.Error("failed to marshal JSON response", "error", err)
		http.Error(w, `{"error":{"code":"INTERNAL_ERROR","message":"failed to encode response","request_id":""}}`, http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if _, err := w.Write(data); err != nil {
		slog.Debug("failed to write HTTP response body", "error", err)
	}
}

// WriteError writes the standardized {"error":{"code","message","request_id"}} envelope.
func WriteError(w http.ResponseWriter, r *http.Request, status int, code, message string) {
	var reqID string
	if r != nil {
		reqID = RequestID(r.Context())
	}
	WriteJSON(w, status, ErrorResponse{
		Error: ErrorBody{
			Code:      code,
			Message:   message,
			RequestID: reqID,
		},
	})
}

// DecodeStrictJSON enforces a byte limit, rejects unknown fields, rejects empty bodies,
// and rejects trailing data after the first JSON object.
func DecodeStrictJSON(w http.ResponseWriter, r *http.Request, dst any, maxBytes int64) error {
	if r.Body == nil {
		return ErrEmptyBody
	}
	if maxBytes <= 0 {
		maxBytes = DefaultMaxBodyBytes
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()

	if err := dec.Decode(dst); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return fmt.Errorf("%w (%d bytes)", ErrPayloadTooLarge, maxErr.Limit)
		}
		if errors.Is(err, io.EOF) {
			return ErrEmptyBody
		}
		return fmt.Errorf("%w: %v", ErrInvalidJSON, err)
	}

	// Ensure no trailing JSON value or garbage follows the first document.
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return fmt.Errorf("%w (%d bytes)", ErrPayloadTooLarge, maxErr.Limit)
		}
		return fmt.Errorf("%w: trailing content after JSON body", ErrInvalidJSON)
	}
	return nil
}

// WriteDecodeError maps DecodeStrictJSON sentinel errors to 413 or 400.
func WriteDecodeError(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, ErrPayloadTooLarge) {
		WriteError(w, r, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", err.Error())
		return
	}
	WriteError(w, r, http.StatusBadRequest, "INVALID_JSON", err.Error())
}

// ParseUUIDParam extracts a Go ServeMux path parameter via r.PathValue and validates UUID syntax.
func ParseUUIDParam(r *http.Request, name string) (string, error) {
	raw := r.PathValue(name)
	id, err := ValidateUUID(raw)
	if err != nil {
		return "", fmt.Errorf("invalid path parameter %q: %w", name, err)
	}
	return id, nil
}

// ValidateUUID checks strict 36-character canonical hex+hyphen UUID format and returns lowercase.
func ValidateUUID(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if len(s) != 36 {
		return "", ErrInvalidUUID
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if c != '-' {
				return "", ErrInvalidUUID
			}
			continue
		}
		isHex := (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
		if !isHex {
			return "", ErrInvalidUUID
		}
	}
	return strings.ToLower(s), nil
}
