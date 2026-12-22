//go:build integration

package auth_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/joho/godotenv"

	"tomato-live/internal/auth"
	"tomato-live/internal/config"
	"tomato-live/internal/database"
	"tomato-live/internal/server"
)

func setupTestServer(t *testing.T, enableEval bool) (*database.Client, *httptest.Server) {
	t.Helper()
	if err := godotenv.Load("../../.env"); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("load root .env: %v", err)
	}
	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	cfg.EnableEvalHooks = enableEval

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	db, err := database.New(ctx, cfg)
	if err != nil {
		t.Fatalf("database.New: %v", err)
	}
	httpSrv, err := server.NewServer(cfg, db)
	if err != nil {
		_ = db.Close()
		t.Fatalf("server.NewServer: %v", err)
	}
	ts := httptest.NewServer(httpSrv.Handler)
	t.Cleanup(func() {
		ts.Close()
		_ = db.Close()
	})
	return db, ts
}

func TestRegisterLoginAndEvalActorsIntegration(t *testing.T) {
	db, ts := setupTestServer(t, true)
	ctx := context.Background()

	// Track created IDs for scoped cleanup.
	email := fmt.Sprintf("rider-int-%d@tomato.local", time.Now().UnixNano())
	var riderUserID, riderID string
	var evalRiderIDs, evalRestIDs, evalCustIDs []string
	t.Cleanup(func() {
		pool := db.Pool()
		rdb := db.Redis()
		if len(evalRestIDs) > 0 {
			rows, err := pool.Query(ctx, `SELECT owner_id FROM restaurants WHERE id = ANY($1::uuid[])`, evalRestIDs)
			if err == nil {
				var ownerIDs []string
				for rows.Next() {
					var oid string
					if rows.Scan(&oid) == nil {
						ownerIDs = append(ownerIDs, oid)
					}
				}
				rows.Close()
				_, _ = pool.Exec(ctx, `DELETE FROM menu_items WHERE restaurant_id = ANY($1::uuid[])`, evalRestIDs)
				_, _ = pool.Exec(ctx, `DELETE FROM restaurants WHERE id = ANY($1::uuid[])`, evalRestIDs)
				if len(ownerIDs) > 0 {
					_, _ = pool.Exec(ctx, `DELETE FROM users WHERE id = ANY($1::uuid[])`, ownerIDs)
				}
			}
		}
		if len(evalRiderIDs) > 0 {
			rows, err := pool.Query(ctx, `SELECT user_id FROM riders WHERE id = ANY($1::uuid[])`, evalRiderIDs)
			if err == nil {
				var userIDs []string
				for rows.Next() {
					var uid string
					if rows.Scan(&uid) == nil {
						userIDs = append(userIDs, uid)
					}
				}
				rows.Close()
				_, _ = pool.Exec(ctx, `DELETE FROM riders WHERE id = ANY($1::uuid[])`, evalRiderIDs)
				if len(userIDs) > 0 {
					_, _ = pool.Exec(ctx, `DELETE FROM users WHERE id = ANY($1::uuid[])`, userIDs)
				}
			}
			for _, rid := range evalRiderIDs {
				_ = rdb.ZRem(ctx, "riders:geo", rid).Err()
				_ = rdb.Del(ctx, "rider:alive:"+rid, "rider:pos:"+rid, "rider:active_orders:"+rid, "rider:owner:"+rid).Err()
			}
		}
		if len(evalCustIDs) > 0 {
			_, _ = pool.Exec(ctx, `DELETE FROM users WHERE id = ANY($1::uuid[])`, evalCustIDs)
		}
		if riderID != "" {
			_, _ = pool.Exec(ctx, `DELETE FROM riders WHERE id = $1`, riderID)
		}
		if riderUserID != "" {
			_, _ = pool.Exec(ctx, `DELETE FROM users WHERE id = $1`, riderUserID)
		}
	})

	// 1. Register rider -> 201 + rider_id created.
	regBody, _ := json.Marshal(map[string]string{
		"email":    email,
		"password": "password123",
		"name":     "Integration Rider",
		"role":     "rider",
	})
	resp, err := http.Post(ts.URL+"/api/auth/register", "application/json", bytes.NewReader(regBody))
	if err != nil {
		t.Fatalf("POST /api/auth/register: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("register status = %d, want 201", resp.StatusCode)
	}
	var regResp auth.AuthResponse
	if err := json.NewDecoder(resp.Body).Decode(&regResp); err != nil {
		t.Fatalf("decode register response: %v", err)
	}
	riderUserID = regResp.User.ID
	if regResp.User.RiderID == nil || *regResp.User.RiderID == "" {
		t.Fatal("expected rider_id to be created on rider registration")
	}
	riderID = *regResp.User.RiderID
	if regResp.Token == "" {
		t.Fatal("expected non-empty JWT on register")
	}

	// 2. Duplicate email -> 409.
	dupResp, err := http.Post(ts.URL+"/api/auth/register", "application/json", bytes.NewReader(regBody))
	if err != nil {
		t.Fatalf("duplicate register: %v", err)
	}
	_ = dupResp.Body.Close()
	if dupResp.StatusCode != http.StatusConflict {
		t.Fatalf("duplicate register status = %d, want 409", dupResp.StatusCode)
	}

	// 3. Admin self-registration blocked -> 403.
	adminBody := `{"email":"badadmin@tomato.local","password":"password123","name":"Bad","role":"admin"}`
	adminResp, err := http.Post(ts.URL+"/api/auth/register", "application/json", bytes.NewBufferString(adminBody))
	if err != nil {
		t.Fatalf("admin register: %v", err)
	}
	_ = adminResp.Body.Close()
	if adminResp.StatusCode != http.StatusForbidden {
		t.Fatalf("admin self-register status = %d, want 403", adminResp.StatusCode)
	}

	// 4. Login with valid password -> 200; wrong password -> 401.
	loginOKBody, _ := json.Marshal(map[string]string{"email": email, "password": "password123"})
	loginOK, err := http.Post(ts.URL+"/api/auth/login", "application/json", bytes.NewReader(loginOKBody))
	if err != nil {
		t.Fatalf("login ok: %v", err)
	}
	_ = loginOK.Body.Close()
	if loginOK.StatusCode != http.StatusOK {
		t.Fatalf("login ok status = %d, want 200", loginOK.StatusCode)
	}

	loginBadBody, _ := json.Marshal(map[string]string{"email": email, "password": "wrong-password"})
	loginBad, err := http.Post(ts.URL+"/api/auth/login", "application/json", bytes.NewReader(loginBadBody))
	if err != nil {
		t.Fatalf("login bad: %v", err)
	}
	_ = loginBad.Body.Close()
	if loginBad.StatusCode != http.StatusUnauthorized {
		t.Fatalf("login bad status = %d, want 401", loginBad.StatusCode)
	}

	// 5. Eval actors hook exact request/response schema (default rider_capacity=2 when omitted).
	evalReq := `{"riders":2,"restaurants":1,"customers":2,"near":{"lat":12.9716,"lng":77.5946}}`
	evalResp, err := http.Post(ts.URL+"/api/eval/actors", "application/json", bytes.NewBufferString(evalReq))
	if err != nil {
		t.Fatalf("POST /api/eval/actors: %v", err)
	}
	defer evalResp.Body.Close()
	if evalResp.StatusCode != http.StatusCreated {
		t.Fatalf("eval actors status = %d, want 201", evalResp.StatusCode)
	}

	var parsed struct {
		Riders []struct {
			ID       string `json:"id"`
			Token    string `json:"token"`
			Capacity int    `json:"capacity"`
		} `json:"riders"`
		Restaurants []struct {
			ID    string `json:"id"`
			Token string `json:"token"`
		} `json:"restaurants"`
		Customers []struct {
			ID    string `json:"id"`
			Token string `json:"token"`
		} `json:"customers"`
	}
	if err := json.NewDecoder(evalResp.Body).Decode(&parsed); err != nil {
		t.Fatalf("decode eval actors: %v", err)
	}
	for _, r := range parsed.Riders {
		evalRiderIDs = append(evalRiderIDs, r.ID)
	}
	for _, r := range parsed.Restaurants {
		evalRestIDs = append(evalRestIDs, r.ID)
	}
	for _, c := range parsed.Customers {
		evalCustIDs = append(evalCustIDs, c.ID)
	}

	if len(parsed.Riders) != 2 || len(parsed.Restaurants) != 1 || len(parsed.Customers) != 2 {
		t.Fatalf("unexpected actor counts: riders=%d restaurants=%d customers=%d",
			len(parsed.Riders), len(parsed.Restaurants), len(parsed.Customers))
	}
	for _, r := range parsed.Riders {
		if r.ID == "" || r.Token == "" || r.Capacity != 2 {
			t.Errorf("unexpected rider actor: %+v", r)
		}
	}
	for _, r := range parsed.Restaurants {
		if r.ID == "" || r.Token == "" {
			t.Errorf("unexpected restaurant actor: %+v", r)
		}
	}
	for _, c := range parsed.Customers {
		if c.ID == "" || c.Token == "" {
			t.Errorf("unexpected customer actor: %+v", c)
		}
	}
}

func TestEvalActorsDisabledReturns404Integration(t *testing.T) {
	_, ts := setupTestServer(t, false)
	resp, err := http.Post(ts.URL+"/api/eval/actors", "application/json", bytes.NewBufferString(`{"riders":1}`))
	if err != nil {
		t.Fatalf("POST /api/eval/actors: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("status = %d, want 404 when ENABLE_EVAL_HOOKS=false", resp.StatusCode)
	}
}
