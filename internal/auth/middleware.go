package auth

import (
	"errors"
	"net/http"
	"strings"

	"tomato-live/internal/httputil"
)

// RequireAuth validates the Bearer HS256 JWT and injects Claims into the request context.
func RequireAuth(signer *Signer, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if signer == nil {
			httputil.WriteError(w, r, http.StatusInternalServerError, "INTERNAL_ERROR", "auth signer not configured")
			return
		}

		token, ok := extractBearerToken(r.Header.Get("Authorization"))
		if !ok {
			httputil.WriteError(w, r, http.StatusUnauthorized, "UNAUTHORIZED", "missing or malformed Authorization Bearer token")
			return
		}

		claims, err := signer.Verify(token)
		if err != nil {
			msg := "invalid token"
			if errors.Is(err, ErrExpiredToken) {
				msg = "token expired"
			}
			httputil.WriteError(w, r, http.StatusUnauthorized, "UNAUTHORIZED", msg)
			return
		}

		ctx := WithClaims(r.Context(), claims)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// RequireRole enforces that the authenticated caller holds one of the allowed RBAC roles.
func RequireRole(roles ...string) func(http.Handler) http.Handler {
	allowed := make(map[string]bool, len(roles))
	for _, role := range roles {
		allowed[role] = true
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			claims, ok := ClaimsFromContext(r.Context())
			if !ok {
				httputil.WriteError(w, r, http.StatusUnauthorized, "UNAUTHORIZED", "authentication required")
				return
			}
			if !allowed[claims.Role] {
				httputil.WriteError(w, r, http.StatusForbidden, "FORBIDDEN", "insufficient role permissions")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func extractBearerToken(header string) (string, bool) {
	parts := strings.Fields(header)
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") || parts[1] == "" {
		return "", false
	}
	return parts[1], true
}
