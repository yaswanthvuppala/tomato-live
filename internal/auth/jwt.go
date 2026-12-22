package auth

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	RoleCustomer   = "customer"
	RoleRestaurant = "restaurant"
	RoleRider      = "rider"
	RoleAdmin      = "admin"

	defaultTokenTTL = 24 * time.Hour
)

type claimsKey struct{}

var (
	ErrInvalidToken = errors.New("invalid token")
	ErrExpiredToken = errors.New("token expired")
)

// Claims contains the JWT payload fields used across Tomato Live.
type Claims struct {
	Sub  string `json:"sub"`
	Role string `json:"role"`
	Iat  int64  `json:"iat"`
	Exp  int64  `json:"exp"`
}

type jwtHeader struct {
	Alg string `json:"alg"`
	Typ string `json:"typ"`
}

// Signer signs and verifies HS256 JWTs using only the Go standard library.
type Signer struct {
	secret []byte
	ttl    time.Duration
	now    func() time.Time
}

// NewSigner validates the secret and builds an HS256 JWT Signer.
func NewSigner(secret string, ttl time.Duration) (*Signer, error) {
	if strings.TrimSpace(secret) == "" {
		return nil, errors.New("jwt secret must not be empty")
	}
	if ttl <= 0 {
		ttl = defaultTokenTTL
	}
	return &Signer{
		secret: []byte(secret),
		ttl:    ttl,
		now:    time.Now,
	}, nil
}

// IsValidRole reports whether role is one of the 4 RBAC roles in users.role CHECK.
func IsValidRole(role string) bool {
	switch role {
	case RoleCustomer, RoleRestaurant, RoleRider, RoleAdmin:
		return true
	default:
		return false
	}
}

// Sign creates a compact HS256 JWT containing sub (user_id), role, iat, and exp.
func (s *Signer) Sign(userID, role string) (string, error) {
	if strings.TrimSpace(userID) == "" {
		return "", errors.New("jwt sub must not be empty")
	}
	if !IsValidRole(role) {
		return "", fmt.Errorf("invalid jwt role %q", role)
	}

	now := s.now().UTC()
	headerBytes, err := json.Marshal(jwtHeader{Alg: "HS256", Typ: "JWT"})
	if err != nil {
		return "", fmt.Errorf("marshal jwt header: %w", err)
	}
	claimsBytes, err := json.Marshal(Claims{
		Sub:  userID,
		Role: role,
		Iat:  now.Unix(),
		Exp:  now.Add(s.ttl).Unix(),
	})
	if err != nil {
		return "", fmt.Errorf("marshal jwt claims: %w", err)
	}

	signingInput := base64.RawURLEncoding.EncodeToString(headerBytes) + "." + base64.RawURLEncoding.EncodeToString(claimsBytes)
	sig := s.computeMAC(signingInput)
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

// Verify validates token structure, HS256 alg header, constant-time HMAC signature,
// claim validity, and expiration timestamp.
func (s *Signer) Verify(token string) (Claims, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return Claims{}, ErrInvalidToken
	}

	headerBytes, err := base64.RawURLEncoding.Strict().DecodeString(parts[0])
	if err != nil {
		return Claims{}, ErrInvalidToken
	}
	var hdr jwtHeader
	if err := json.Unmarshal(headerBytes, &hdr); err != nil {
		return Claims{}, ErrInvalidToken
	}
	// Strictly require HS256 to block alg="none" and algorithm-confusion attacks.
	if hdr.Alg != "HS256" {
		return Claims{}, ErrInvalidToken
	}

	gotSig, err := base64.RawURLEncoding.Strict().DecodeString(parts[2])
	if err != nil {
		return Claims{}, ErrInvalidToken
	}
	signingInput := parts[0] + "." + parts[1]
	wantSig := s.computeMAC(signingInput)
	if !hmac.Equal(gotSig, wantSig) {
		return Claims{}, ErrInvalidToken
	}

	claimsBytes, err := base64.RawURLEncoding.Strict().DecodeString(parts[1])
	if err != nil {
		return Claims{}, ErrInvalidToken
	}
	var claims Claims
	if err := json.Unmarshal(claimsBytes, &claims); err != nil {
		return Claims{}, ErrInvalidToken
	}
	if strings.TrimSpace(claims.Sub) == "" || !IsValidRole(claims.Role) || claims.Exp <= 0 {
		return Claims{}, ErrInvalidToken
	}
	if s.now().UTC().Unix() >= claims.Exp {
		return Claims{}, ErrExpiredToken
	}
	return claims, nil
}

func (s *Signer) computeMAC(signingInput string) []byte {
	mac := hmac.New(sha256.New, s.secret)
	_, _ = mac.Write([]byte(signingInput))
	return mac.Sum(nil)
}

// WithClaims attaches verified JWT claims to ctx using an unexported typed key.
func WithClaims(ctx context.Context, claims Claims) context.Context {
	return context.WithValue(ctx, claimsKey{}, claims)
}

// ClaimsFromContext retrieves verified JWT claims from ctx.
func ClaimsFromContext(ctx context.Context) (Claims, bool) {
	claims, ok := ctx.Value(claimsKey{}).(Claims)
	return claims, ok
}
