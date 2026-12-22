package httputil

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestWriteErrorIncludesRequestID(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/test", nil)
	req = req.WithContext(WithRequestID(req.Context(), "req-abc-123"))
	rec := httptest.NewRecorder()

	WriteError(rec, req, http.StatusConflict, "CONFLICT", "state changed")

	if rec.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", ct)
	}

	var got ErrorResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got.Error.Code != "CONFLICT" || got.Error.Message != "state changed" || got.Error.RequestID != "req-abc-123" {
		t.Fatalf("unexpected error envelope: %+v", got)
	}
}

func TestDecodeStrictJSON(t *testing.T) {
	type payload struct {
		Name string `json:"name"`
	}

	tests := []struct {
		name    string
		body    string
		limit   int64
		wantErr error
	}{
		{"valid", `{"name":"pasta"}`, 1024, nil},
		{"unknown field", `{"name":"pasta","extra":1}`, 1024, ErrInvalidJSON},
		{"empty body", ``, 1024, ErrEmptyBody},
		{"trailing json", `{"name":"a"}{"name":"b"}`, 1024, ErrInvalidJSON},
		{"too large", `{"name":"` + strings.Repeat("x", 100) + `"}`, 32, ErrPayloadTooLarge},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(tc.body))
			rec := httptest.NewRecorder()
			var dst payload
			err := DecodeStrictJSON(rec, req, &dst, tc.limit)
			if tc.wantErr == nil {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want errors.Is(%v)", err, tc.wantErr)
			}
		})
	}
}

func TestParseUUIDParam(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /items/{id}", func(w http.ResponseWriter, r *http.Request) {
		id, err := ParseUUIDParam(r, "id")
		if err != nil {
			WriteError(w, r, http.StatusBadRequest, "INVALID_ID", err.Error())
			return
		}
		WriteJSON(w, http.StatusOK, map[string]string{"id": id})
	})

	reqOK := httptest.NewRequest(http.MethodGet, "/items/550E8400-E29B-41D4-A716-446655440000", nil)
	recOK := httptest.NewRecorder()
	mux.ServeHTTP(recOK, reqOK)
	if recOK.Code != http.StatusOK {
		t.Fatalf("valid UUID status = %d, want 200", recOK.Code)
	}
	if !strings.Contains(recOK.Body.String(), "550e8400-e29b-41d4-a716-446655440000") {
		t.Fatalf("expected lowercased UUID, got %s", recOK.Body.String())
	}

	for _, bad := range []string{"not-a-uuid", "550e8400e29b41d4a716446655440000", "550e8400-e29b-41d4-a716-44665544000g"} {
		req := httptest.NewRequest(http.MethodGet, "/items/"+bad, nil)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("bad UUID %q status = %d, want 400", bad, rec.Code)
		}
	}
}
