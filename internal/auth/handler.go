package auth

import (
	"errors"
	"log/slog"
	"net/http"

	"tomato-live/internal/httputil"
)

// HandleRegister handles POST /api/auth/register.
func (s *Service) HandleRegister(w http.ResponseWriter, r *http.Request) {
	var req RegisterRequest
	if err := httputil.DecodeStrictJSON(w, r, &req, 0); err != nil {
		httputil.WriteDecodeError(w, r, err)
		return
	}

	resp, err := s.Register(r.Context(), req)
	if err != nil {
		switch {
		case errors.Is(err, ErrValidation):
			httputil.WriteError(w, r, http.StatusBadRequest, "VALIDATION_ERROR", err.Error())
		case errors.Is(err, ErrForbiddenRole):
			httputil.WriteError(w, r, http.StatusForbidden, "FORBIDDEN", err.Error())
		case errors.Is(err, ErrEmailTaken):
			httputil.WriteError(w, r, http.StatusConflict, "EMAIL_TAKEN", "email is already registered")
		default:
			slog.Error("register failed", "error", err, "request_id", httputil.RequestID(r.Context()))
			httputil.WriteError(w, r, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to register user")
		}
		return
	}

	httputil.WriteJSON(w, http.StatusCreated, resp)
}

// HandleLogin handles POST /api/auth/login.
func (s *Service) HandleLogin(w http.ResponseWriter, r *http.Request) {
	var req LoginRequest
	if err := httputil.DecodeStrictJSON(w, r, &req, 0); err != nil {
		httputil.WriteDecodeError(w, r, err)
		return
	}

	resp, err := s.Login(r.Context(), req)
	if err != nil {
		if errors.Is(err, ErrInvalidCredentials) {
			httputil.WriteError(w, r, http.StatusUnauthorized, "INVALID_CREDENTIALS", "invalid email or password")
			return
		}
		slog.Error("login failed", "error", err, "request_id", httputil.RequestID(r.Context()))
		httputil.WriteError(w, r, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to login")
		return
	}

	httputil.WriteJSON(w, http.StatusOK, resp)
}

// HandleEvalActors handles POST /api/eval/actors (registered only when ENABLE_EVAL_HOOKS=true).
func (s *Service) HandleEvalActors(w http.ResponseWriter, r *http.Request) {
	var req EvalActorsRequest
	if err := httputil.DecodeStrictJSON(w, r, &req, 0); err != nil {
		httputil.WriteDecodeError(w, r, err)
		return
	}

	resp, err := s.CreateEvalActors(r.Context(), req)
	if err != nil {
		if errors.Is(err, ErrValidation) {
			httputil.WriteError(w, r, http.StatusBadRequest, "VALIDATION_ERROR", err.Error())
			return
		}
		slog.Error("eval actors provisioning failed", "error", err, "request_id", httputil.RequestID(r.Context()))
		httputil.WriteError(w, r, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to provision eval actors")
		return
	}

	httputil.WriteJSON(w, http.StatusCreated, resp)
}
