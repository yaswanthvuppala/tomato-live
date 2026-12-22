package auth

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestHashAndCheckPassword(t *testing.T) {
	hash, err := HashPassword("strong-secret-123")
	if err != nil {
		t.Fatalf("HashPassword failed: %v", err)
	}
	if hash == "strong-secret-123" {
		t.Fatal("password hash must not equal plaintext")
	}
	if err := CheckPassword(hash, "strong-secret-123"); err != nil {
		t.Fatalf("CheckPassword failed on valid password: %v", err)
	}
	if err := CheckPassword(hash, "wrong-password"); err == nil {
		t.Fatal("CheckPassword succeeded on wrong password")
	}

	if _, err := HashPassword("short"); !errors.Is(err, ErrInvalidPasswordLength) {
		t.Errorf("short password err = %v, want ErrInvalidPasswordLength", err)
	}
	if _, err := HashPassword(strings.Repeat("a", 73)); !errors.Is(err, ErrInvalidPasswordLength) {
		t.Errorf("73-byte password err = %v, want ErrInvalidPasswordLength", err)
	}
}

func TestJWTSignVerifyAndRejections(t *testing.T) {
	now := time.Unix(1700000000, 0).UTC()
	signer, err := NewSigner("super-secret-key", time.Hour)
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}
	signer.now = func() time.Time { return now }

	token, err := signer.Sign("user-123", RoleCustomer)
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}

	claims, err := signer.Verify(token)
	if err != nil {
		t.Fatalf("Verify valid token: %v", err)
	}
	if claims.Sub != "user-123" || claims.Role != RoleCustomer || claims.Exp != now.Add(time.Hour).Unix() {
		t.Fatalf("unexpected claims: %+v", claims)
	}

	// Expired token
	signer.now = func() time.Time { return now.Add(time.Hour) }
	if _, err := signer.Verify(token); !errors.Is(err, ErrExpiredToken) {
		t.Fatalf("expired verify err = %v, want ErrExpiredToken", err)
	}
	signer.now = func() time.Time { return now }

	// Wrong secret
	otherSigner, _ := NewSigner("different-secret", time.Hour)
	otherSigner.now = func() time.Time { return now }
	if _, err := otherSigner.Verify(token); !errors.Is(err, ErrInvalidToken) {
		t.Fatalf("wrong secret err = %v, want ErrInvalidToken", err)
	}

	// Tampered payload
	parts := strings.Split(token, ".")
	tamperedPayload := base64.RawURLEncoding.EncodeToString([]byte(`{"sub":"user-123","role":"admin","iat":1700000000,"exp":1700003600}`))
	if _, err := signer.Verify(parts[0] + "." + tamperedPayload + "." + parts[2]); !errors.Is(err, ErrInvalidToken) {
		t.Fatalf("tampered payload err = %v, want ErrInvalidToken", err)
	}

	// Algorithm "none" confusion attack
	noneHdr := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none","typ":"JWT"}`))
	if _, err := signer.Verify(noneHdr + "." + parts[1] + "." + parts[2]); !errors.Is(err, ErrInvalidToken) {
		t.Fatalf("alg=none err = %v, want ErrInvalidToken", err)
	}
}

func TestRequireAuthAndRequireRole(t *testing.T) {
	signer, err := NewSigner("middleware-secret", time.Hour)
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}

	okHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		claims, ok := ClaimsFromContext(r.Context())
		if !ok {
			t.Fatal("claims missing from context")
		}
		_ = json.NewEncoder(w).Encode(claims)
	})

	protected := RequireAuth(signer, RequireRole(RoleRestaurant, RoleAdmin)(okHandler))

	// Missing Authorization header -> 401
	rec := httptest.NewRecorder()
	protected.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/x", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("missing token status = %d, want 401", rec.Code)
	}

	// Valid customer token on restaurant-only route -> 403
	custToken, _ := signer.Sign("cust-1", RoleCustomer)
	req403 := httptest.NewRequest(http.MethodPost, "/x", nil)
	req403.Header.Set("Authorization", "Bearer "+custToken)
	rec403 := httptest.NewRecorder()
	protected.ServeHTTP(rec403, req403)
	if rec403.Code != http.StatusForbidden {
		t.Fatalf("wrong role status = %d, want 403", rec403.Code)
	}

	// Valid restaurant token -> 200
	restToken, _ := signer.Sign("rest-user-1", RoleRestaurant)
	req200 := httptest.NewRequest(http.MethodPost, "/x", nil)
	req200.Header.Set("Authorization", "Bearer "+restToken)
	rec200 := httptest.NewRecorder()
	protected.ServeHTTP(rec200, req200)
	if rec200.Code != http.StatusOK {
		t.Fatalf("allowed role status = %d, want 200", rec200.Code)
	}
}
