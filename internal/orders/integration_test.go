//go:build integration

package orders_test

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
	"sync"
	"testing"
	"time"

	"github.com/joho/godotenv"

	"tomato-live/internal/auth"
	"tomato-live/internal/config"
	"tomato-live/internal/database"
	"tomato-live/internal/orders"
	"tomato-live/internal/server"
)

func setupTestEnv(t *testing.T) (*database.Client, *httptest.Server) {
	t.Helper()
	if err := godotenv.Load("../../.env"); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("load root .env: %v", err)
	}
	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	cfg.EnableEvalHooks = true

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

func doJSON(t *testing.T, method, url, token string, headers map[string]string, body any) (int, []byte, http.Header) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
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
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return resp.StatusCode, respBody, resp.Header
}

func TestOrdersIdempotencyConcurrencyAndRBACIntegration(t *testing.T) {
	db, ts := setupTestEnv(t)
	ctx := context.Background()

	// Provision actors through the real POST /api/eval/actors hook.
	code, raw, _ := doJSON(t, http.MethodPost, ts.URL+"/api/eval/actors", "", nil, map[string]any{
		"riders":         1,
		"restaurants":    1,
		"customers":      2,
		"near":           map[string]float64{"lat": 12.9716, "lng": 77.5946},
		"rider_capacity": 3,
	})
	if code != http.StatusCreated {
		t.Fatalf("eval actors status = %d, body = %s", code, raw)
	}
	var actors auth.EvalActorsResponse
	if err := json.Unmarshal(raw, &actors); err != nil {
		t.Fatalf("decode actors: %v", err)
	}
	rider := actors.Riders[0]
	restaurant := actors.Restaurants[0]
	cust1 := actors.Customers[0]
	cust2 := actors.Customers[1]

	// Cleanup only rows created by this test in reverse FK dependency order.
	t.Cleanup(func() {
		pool := db.Pool()
		var restOwnerID, riderUserID string
		_ = pool.QueryRow(ctx, `SELECT owner_id FROM restaurants WHERE id = $1`, restaurant.ID).Scan(&restOwnerID)
		_ = pool.QueryRow(ctx, `SELECT user_id FROM riders WHERE id = $1`, rider.ID).Scan(&riderUserID)

		_, _ = pool.Exec(ctx, `DELETE FROM idempotency_keys WHERE user_id = ANY($1::uuid[])`, []string{cust1.ID, cust2.ID})
		_, _ = pool.Exec(ctx, `DELETE FROM payments WHERE order_id IN (SELECT id FROM orders WHERE customer_id = ANY($1::uuid[]))`, []string{cust1.ID, cust2.ID})
		_, _ = pool.Exec(ctx, `DELETE FROM order_status_history WHERE order_id IN (SELECT id FROM orders WHERE customer_id = ANY($1::uuid[]))`, []string{cust1.ID, cust2.ID})
		_, _ = pool.Exec(ctx, `DELETE FROM order_items WHERE order_id IN (SELECT id FROM orders WHERE customer_id = ANY($1::uuid[]))`, []string{cust1.ID, cust2.ID})
		_, _ = pool.Exec(ctx, `DELETE FROM orders WHERE customer_id = ANY($1::uuid[])`, []string{cust1.ID, cust2.ID})
		_, _ = pool.Exec(ctx, `DELETE FROM menu_items WHERE restaurant_id = $1`, restaurant.ID)
		_, _ = pool.Exec(ctx, `DELETE FROM restaurants WHERE id = $1`, restaurant.ID)
		_, _ = pool.Exec(ctx, `DELETE FROM riders WHERE id = $1`, rider.ID)
		_ = db.Redis().ZRem(ctx, "riders:geo", rider.ID).Err()
		_ = db.Redis().Del(ctx, "rider:alive:"+rider.ID, "rider:pos:"+rider.ID, "rider:active_orders:"+rider.ID, "rider:owner:"+rider.ID).Err()
		userIDs := []string{cust1.ID, cust2.ID}
		if restOwnerID != "" {
			userIDs = append(userIDs, restOwnerID)
		}
		if riderUserID != "" {
			userIDs = append(userIDs, riderUserID)
		}
		_, _ = pool.Exec(ctx, `DELETE FROM users WHERE id = ANY($1::uuid[])`, userIDs)
	})

	// Fetch seeded default menu item.
	code, raw, _ = doJSON(t, http.MethodGet, ts.URL+"/api/restaurants/"+restaurant.ID+"/menu", "", nil, nil)
	if code != http.StatusOK {
		t.Fatalf("GET menu status = %d, body = %s", code, raw)
	}
	var menuResp struct {
		Items []orders.MenuItem `json:"items"`
	}
	if err := json.Unmarshal(raw, &menuResp); err != nil {
		t.Fatalf("decode menu: %v", err)
	}
	if len(menuResp.Items) != 1 {
		t.Fatalf("expected 1 default menu item, got %d", len(menuResp.Items))
	}
	menuItem := menuResp.Items[0]

	// (a) Concurrent + duplicate POST /api/orders with same Idempotency-Key -> exactly 1 order row.
	idemKey := fmt.Sprintf("idem-%d", time.Now().UnixNano())
	orderPayload := map[string]any{
		"restaurant_id":    restaurant.ID,
		"delivery_lat":     12.9720,
		"delivery_lng":     77.5950,
		"delivery_address": "12 MG Road, Bengaluru",
		"items": []map[string]any{
			{"menu_item_id": menuItem.ID, "quantity": 2},
		},
	}

	const dupWorkers = 5
	statuses := make([]int, dupWorkers)
	orderIDs := make([]string, dupWorkers)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < dupWorkers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			st, body, _ := doJSON(t, http.MethodPost, ts.URL+"/api/orders", cust1.Token, map[string]string{
				"Idempotency-Key": idemKey,
			}, orderPayload)
			statuses[idx] = st
			var ord orders.Order
			if err := json.Unmarshal(body, &ord); err == nil {
				orderIDs[idx] = ord.ID
			}
		}(i)
	}
	close(start)
	wg.Wait()

	firstOrderID := ""
	for i := 0; i < dupWorkers; i++ {
		if statuses[i] != http.StatusCreated {
			t.Fatalf("worker %d status = %d, want 201", i, statuses[i])
		}
		if orderIDs[i] == "" {
			t.Fatalf("worker %d returned empty order ID", i)
		}
		if firstOrderID == "" {
			firstOrderID = orderIDs[i]
		} else if orderIDs[i] != firstOrderID {
			t.Fatalf("idempotency broken: got two order IDs %s vs %s", firstOrderID, orderIDs[i])
		}
	}

	var orderCount int
	if err := db.Pool().QueryRow(ctx, `SELECT COUNT(*) FROM orders WHERE customer_id = $1`, cust1.ID).Scan(&orderCount); err != nil {
		t.Fatalf("count orders: %v", err)
	}
	if orderCount != 1 {
		t.Fatalf("orders count = %d, want 1", orderCount)
	}

	// Sequential replay check sets X-Idempotent-Replay: true and server-computed total_paise.
	code, raw, hdr := doJSON(t, http.MethodPost, ts.URL+"/api/orders", cust1.Token, map[string]string{
		"Idempotency-Key": idemKey,
	}, orderPayload)
	if code != http.StatusCreated || hdr.Get("X-Idempotent-Replay") != "true" {
		t.Fatalf("replay status=%d header=%q body=%s", code, hdr.Get("X-Idempotent-Replay"), raw)
	}
	var createdOrder orders.Order
	if err := json.Unmarshal(raw, &createdOrder); err != nil {
		t.Fatalf("decode order: %v", err)
	}
	if createdOrder.TotalPaise != menuItem.PricePaise*2 {
		t.Fatalf("total_paise = %d, want %d", createdOrder.TotalPaise, menuItem.PricePaise*2)
	}
	if createdOrder.Status != orders.StatusPendingPayment {
		t.Fatalf("initial status = %q, want %q", createdOrder.Status, orders.StatusPendingPayment)
	}

	// (b) Same Idempotency-Key with different body -> 422 IDEMPOTENCY_KEY_REUSED.
	diffPayload := map[string]any{
		"restaurant_id":    restaurant.ID,
		"delivery_lat":     12.9720,
		"delivery_lng":     77.5950,
		"delivery_address": "99 Indiranagar, Bengaluru",
		"items": []map[string]any{
			{"menu_item_id": menuItem.ID, "quantity": 1},
		},
	}
	code, raw, _ = doJSON(t, http.MethodPost, ts.URL+"/api/orders", cust1.Token, map[string]string{
		"Idempotency-Key": idemKey,
	}, diffPayload)
	if code != http.StatusUnprocessableEntity {
		t.Fatalf("reused key status = %d, want 422 (body=%s)", code, raw)
	}

	// (d) Wrong role / non-owner gets 403.
	code, _, _ = doJSON(t, http.MethodGet, ts.URL+"/api/orders/"+firstOrderID, cust2.Token, nil, nil)
	if code != http.StatusForbidden {
		t.Fatalf("other customer GET order status = %d, want 403", code)
	}
	code, _, _ = doJSON(t, http.MethodPost, ts.URL+"/api/restaurants/"+restaurant.ID+"/menu", rider.Token, nil, map[string]any{
		"name":        "Hack Item",
		"price_paise": 100,
	})
	if code != http.StatusForbidden {
		t.Fatalf("rider creating menu item status = %d, want 403", code)
	}
	// Advance order to PLACED without settling payment yet -> restaurant accept must fail with 409 PAYMENT_REQUIRED.
	if _, err := db.Pool().Exec(ctx, `UPDATE orders SET status = 'PLACED', placed_at = NOW() WHERE id = $1`, firstOrderID); err != nil {
		t.Fatalf("seed PLACED status: %v", err)
	}
	code, raw, _ = doJSON(t, http.MethodPost, ts.URL+"/api/orders/"+firstOrderID+"/status", restaurant.Token, nil, map[string]string{
		"status": orders.StatusAccepted,
	})
	if code != http.StatusConflict {
		t.Fatalf("unpaid PLACED -> ACCEPTED status = %d, want 409 (body=%s)", code, raw)
	}

	// Simulate M6 payment settlement so PLACED -> ACCEPTED can proceed.
	if _, err := db.Pool().Exec(ctx, `UPDATE payments SET status = 'SUCCEEDED', updated_at = NOW() WHERE order_id = $1`, firstOrderID); err != nil {
		t.Fatalf("seed SUCCEEDED payment: %v", err)
	}

	// Customer trying a restaurant-only PLACED -> ACCEPTED transition gets 403.
	code, _, _ = doJSON(t, http.MethodPost, ts.URL+"/api/orders/"+firstOrderID+"/status", cust1.Token, nil, map[string]string{
		"status": orders.StatusAccepted,
	})
	if code != http.StatusForbidden {
		t.Fatalf("customer accepting order status = %d, want 403", code)
	}

	// (c) Concurrent POST /api/orders/{id}/status racing PLACED -> ACCEPTED -> exactly one 200 and others 409.
	const raceWorkers = 5
	raceCodes := make([]int, raceWorkers)
	var wg2 sync.WaitGroup
	start2 := make(chan struct{})
	for i := 0; i < raceWorkers; i++ {
		wg2.Add(1)
		go func(idx int) {
			defer wg2.Done()
			<-start2
			st, _, _ := doJSON(t, http.MethodPost, ts.URL+"/api/orders/"+firstOrderID+"/status", restaurant.Token, nil, map[string]string{
				"status": orders.StatusAccepted,
				"reason": "kitchen accepted",
			})
			raceCodes[idx] = st
		}(i)
	}
	close(start2)
	wg2.Wait()

	var okCount, conflictCount int
	for _, st := range raceCodes {
		switch st {
		case http.StatusOK:
			okCount++
		case http.StatusConflict:
			conflictCount++
		default:
			t.Fatalf("unexpected race status code: %d", st)
		}
	}
	if okCount != 1 || conflictCount != raceWorkers-1 {
		t.Fatalf("concurrent status race got %d x 200 and %d x 409, want 1 x 200 and %d x 409",
			okCount, conflictCount, raceWorkers-1)
	}

	var acceptedHistCount int
	if err := db.Pool().QueryRow(ctx, `
		SELECT COUNT(*) FROM order_status_history
		WHERE order_id = $1 AND to_status = 'ACCEPTED'`, firstOrderID).Scan(&acceptedHistCount); err != nil {
		t.Fatalf("count history: %v", err)
	}
	if acceptedHistCount != 1 {
		t.Fatalf("ACCEPTED history rows = %d, want 1", acceptedHistCount)
	}

	// Verify GET /api/orders/{id}/history returns chronological [PENDING_PAYMENT, ACCEPTED].
	code, raw, _ = doJSON(t, http.MethodGet, ts.URL+"/api/orders/"+firstOrderID+"/history", cust1.Token, nil, nil)
	if code != http.StatusOK {
		t.Fatalf("GET history status = %d, body = %s", code, raw)
	}
	var histResp struct {
		History []orders.StatusHistoryEntry `json:"history"`
	}
	if err := json.Unmarshal(raw, &histResp); err != nil {
		t.Fatalf("decode history: %v", err)
	}
	if len(histResp.History) != 2 {
		t.Fatalf("history len = %d, want 2", len(histResp.History))
	}
	if histResp.History[0].ToStatus != orders.StatusPendingPayment || histResp.History[1].ToStatus != orders.StatusAccepted {
		t.Fatalf("unexpected history sequence: %+v", histResp.History)
	}
}
