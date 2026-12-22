package auth

import (
	"errors"
	"fmt"

	"golang.org/x/crypto/bcrypt"
)

const (
	minPasswordLen = 8
	maxPasswordLen = 72 // bcrypt silently truncates inputs beyond 72 bytes.
)

var ErrInvalidPasswordLength = errors.New("password must be between 8 and 72 bytes")

// HashPassword validates password length and hashes it using bcrypt.DefaultCost.
func HashPassword(plain string) (string, error) {
	if len(plain) < minPasswordLen || len(plain) > maxPasswordLen {
		return "", ErrInvalidPasswordLength
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(plain), bcrypt.DefaultCost)
	if err != nil {
		return "", fmt.Errorf("hash password: %w", err)
	}
	return string(hash), nil
}

// CheckPassword verifies a plaintext password against a stored bcrypt hash.
func CheckPassword(hash, plain string) error {
	return bcrypt.CompareHashAndPassword([]byte(hash), []byte(plain))
}
