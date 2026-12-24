//go:build integration

package support_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/joho/godotenv"

	"tomato-live/internal/auth"
	"tomato-live/internal/config"
	"tomato-live/internal/database"
	"tomato-live/internal/orders"
	"tomato-live/internal/riders"
	"tomato-live/internal/server"
	"tomato-live/internal/support"
)

func doJSON(t *testing.T, method, url, token string, headers map[string]string, body any) (int, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		raw, _ := json.Marshal(body)
		reader = bytes.NewReader(raw)
	}
	req, _ := http.NewRequest(method, url, reader)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, data
}

func TestSupportAskGroundedFallbackAndRBACIntegration(t *testing.T) {
	if err := godotenv.Load("../../.env"); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("load root .env: %v", err)
	}
	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	cfg.EnableEvalHooks = true
	cfg.LLMAPIKey = "" // force deterministic offline FallbackResponder

	initCtx, initCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer initCancel()

	db, err := database.New(initCtx, cfg)
	if err != nil {
		t.Fatalf("database.New: %v", err)
	}
	app, err := server.NewApp(cfg, db)
	if err != nil {
		_ = db.Close()
		t.Fatalf("server.NewApp: %v", err)
	}
	ts := httptest.NewServer(app.HTTPServer.Handler)
	t.Cleanup(func() {
		ts.Close()
		_ = db.Close()
	})

	ctx := context.Background()
	code, raw := doJSON(t, http.MethodPost, ts.URL+"/api/eval/actors", "", nil, map[string]any{
		"riders": 1, "restaurants": 1, "customers": 2,
		"near": map[string]float64{"lat": 17.0000, "lng": 77.5000},
	})
	if code != http.StatusCreated {
		t.Fatalf("eval actors = %d body=%s", code, raw)
	}
	var actors auth.EvalActorsResponse
	_ = json.Unmarshal(raw, &actors)
	rider, rest, cust1, cust2 := actors.Riders[0], actors.Restaurants[0], actors.Customers[0], actors.Customers[1]

	var orderID, adminID string
	t.Cleanup(func() {
		pool := db.Pool()
		rdb := db.Redis()
		var restOwnerID, riderUserID string
		_ = pool.QueryRow(ctx, `SELECT owner_id FROM restaurants WHERE id = $1`, rest.ID).Scan(&restOwnerID)
		_ = pool.QueryRow(ctx, `SELECT user_id FROM riders WHERE id = $1`, rider.ID).Scan(&riderUserID)

		if orderID != "" {
			_, _ = pool.Exec(ctx, `DELETE FROM payments WHERE order_id = $1`, orderID)
			_, _ = pool.Exec(ctx, `DELETE FROM order_status_history WHERE order_id = $1`, orderID)
			_, _ = pool.Exec(ctx, `DELETE FROM order_items WHERE order_id = $1`, orderID)
			_, _ = pool.Exec(ctx, `DELETE FROM orders WHERE id = $1`, orderID)
		}
		_, _ = pool.Exec(ctx, `DELETE FROM idempotency_keys WHERE user_id = ANY($1::uuid[])`, []string{cust1.ID, cust2.ID})
		_, _ = pool.Exec(ctx, `DELETE FROM menu_items WHERE restaurant_id = $1`, rest.ID)
		_, _ = pool.Exec(ctx, `DELETE FROM restaurants WHERE id = $1`, rest.ID)
		_, _ = pool.Exec(ctx, `DELETE FROM riders WHERE id = $1`, rider.ID)
		_ = rdb.ZRem(ctx, riders.GeoKey, rider.ID).Err()
		_ = rdb.Del(ctx, riders.AliveKey(rider.ID), riders.PosKey(rider.ID), riders.ActiveOrdersKey(rider.ID), riders.OwnerKey(rider.ID)).Err()
		userIDs := []string{cust1.ID, cust2.ID}
		if restOwnerID != "" {
			userIDs = append(userIDs, restOwnerID)
		}
		if riderUserID != "" {
			userIDs = append(userIDs, riderUserID)
		}
		if adminID != "" {
			userIDs = append(userIDs, adminID)
		}
		_, _ = pool.Exec(ctx, `DELETE FROM users WHERE id = ANY($1::uuid[])`, userIDs)
	})

	// Create order for cust1 and backdate created_at so ClassifyDelay returns PAYMENT_DELAY.
	code, raw = doJSON(t, http.MethodGet, ts.URL+"/api/restaurants/"+rest.ID+"/menu", "", nil, nil)
	var menu struct {
		Items []orders.MenuItem `json:"items"`
	}
	_ = json.Unmarshal(raw, &menu)

	code, raw = doJSON(t, http.MethodPost, ts.URL+"/api/orders", cust1.Token, map[string]string{
		"Idempotency-Key": fmt.Sprintf("sup-idem-%d", time.Now().UnixNano()),
	}, map[string]any{
		"restaurant_id": rest.ID, "delivery_lat": 17.01, "delivery_lng": 77.51,
		"delivery_address": "1 Support Ave",
		"items":            []map[string]any{{"menu_item_id": menu.Items[0].ID, "quantity": 1}},
	})
	if code != http.StatusCreated {
		t.Fatalf("create order = %d body=%s", code, raw)
	}
	var ord orders.Order
	_ = json.Unmarshal(raw, &ord)
	orderID = ord.ID
	_, _ = db.Pool().Exec(ctx, `UPDATE orders SET created_at = NOW() - INTERVAL '10 minutes' WHERE id = $1`, orderID)

	// 1. Customer asking about own order -> 200 grounded fallback answer.
	code, raw = doJSON(t, http.MethodPost, ts.URL+"/api/support/ask", cust1.Token, nil, map[string]string{
		"order_id": orderID, "question": "Why is my order delayed?",
	})
	if code != http.StatusOK {
		t.Fatalf("cust1 support ask = %d body=%s", code, raw)
	}
	var resp support.AskResponse
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatalf("decode AskResponse: %v", err)
	}
	if resp.DelayClassification.PrimaryReason != support.ReasonPaymentDelay {
		t.Fatalf("primary_reason = %q, want PAYMENT_DELAY", resp.DelayClassification.PrimaryReason)
	}
	if resp.ModelUsed != "fallback-rule-based" || len(resp.ToolCallsUsed) != 3 {
		t.Fatalf("unexpected metadata: model=%q tools=%v", resp.ModelUsed, resp.ToolCallsUsed)
	}

	// 2. Different customer -> 403.
	code, _ = doJSON(t, http.MethodPost, ts.URL+"/api/support/ask", cust2.Token, nil, map[string]string{
		"order_id": orderID, "question": "Peek at another order",
	})
	if code != http.StatusForbidden {
		t.Fatalf("cust2 support ask = %d, want 403", code)
	}

	// 3. Admin -> 200 on any order.
	signer, _ := auth.NewSigner(cfg.JWTSecret, time.Hour)
	adminID = "00000000-0000-0000-0000-00000000aaaa"
	adminToken, _ := signer.Sign(adminID, auth.RoleAdmin)
	code, _ = doJSON(t, http.MethodPost, ts.URL+"/api/support/ask", adminToken, nil, map[string]string{
		"order_id": orderID, "question": "Ops check",
	})
	if code != http.StatusOK {
		t.Fatalf("admin support ask = %d, want 200", code)
	}
}
