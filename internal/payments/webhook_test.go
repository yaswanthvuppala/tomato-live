package payments

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"testing"
	"time"
)

func signForTest(secret string, ts int64, rawBody []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(fmt.Sprintf("%d.", ts)))
	_, _ = mac.Write(rawBody)
	return fmt.Sprintf("t=%d,v1=%s", ts, hex.EncodeToString(mac.Sum(nil)))
}

func TestParseAndVerifySignature(t *testing.T) {
	const secret = "whsec_aiopen_r2_test"
	now := time.Unix(1700000000, 0).UTC()
	body := []byte(`{"id":"evt_1","type":"payment.succeeded","data":{"order_id":"550e8400-e29b-41d4-a716-446655440000","amount":59800}}`)

	// Valid signature.
	hdr := signForTest(secret, now.Unix(), body)
	sigTime, err := ParseAndVerifySignature(hdr, body, secret, now)
	if err != nil {
		t.Fatalf("valid signature rejected: %v", err)
	}
	if sigTime.Unix() != now.Unix() {
		t.Fatalf("sigTime = %d, want %d", sigTime.Unix(), now.Unix())
	}

	// Tampered 1 byte in body.
	tampered := append([]byte(nil), body...)
	tampered[len(tampered)-2] = '1'
	if _, err := ParseAndVerifySignature(hdr, tampered, secret, now); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("tampered body err = %v, want ErrInvalidSignature", err)
	}

	// Extra trailing whitespace alters raw bytes -> must fail HMAC verification.
	whitespace := append(append([]byte(nil), body...), ' ')
	if _, err := ParseAndVerifySignature(hdr, whitespace, secret, now); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("whitespace-altered body err = %v, want ErrInvalidSignature", err)
	}

	// Expired timestamp (> 300s old).
	oldHdr := signForTest(secret, now.Unix()-301, body)
	if _, err := ParseAndVerifySignature(oldHdr, body, secret, now); !errors.Is(err, ErrSignatureExpired) {
		t.Fatalf("expired timestamp err = %v, want ErrSignatureExpired", err)
	}

	// Future timestamp (> 60s ahead).
	futureHdr := signForTest(secret, now.Unix()+61, body)
	if _, err := ParseAndVerifySignature(futureHdr, body, secret, now); !errors.Is(err, ErrSignatureExpired) {
		t.Fatalf("future timestamp err = %v, want ErrSignatureExpired", err)
	}

	// Missing / malformed headers.
	for _, bad := range []string{"", "t=1700000000", "v1=abcd", "t=abc,v1=abcd", hdr + ",extra=1", "t=1,t=2,v1=abcd"} {
		if _, err := ParseAndVerifySignature(bad, body, secret, now); !errors.Is(err, ErrInvalidSignature) {
			t.Errorf("header %q err = %v, want ErrInvalidSignature", bad, err)
		}
	}
}
