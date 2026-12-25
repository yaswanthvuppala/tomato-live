//go:build integration

package orders_test

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"tomato-live/internal/auth"
	"tomato-live/internal/config"
	"tomato-live/internal/orders"
	"tomato-live/internal/riders"
)

func signWebhook(secret string, ts int64, rawBody []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(fmt.Sprintf("%d.", ts)))
	_, _ = mac.Write(rawBody)
	return fmt.Sprintf("t=%d,v1=%s", ts, hex.EncodeToString(mac.Sum(nil)))
}

func TestOneWayOrderLifecycleFSMOverHTTPIntegration(t *testing.T) {
	db, ts := setupTestEnv(t)
	ctx := context.Background()

	code, raw, _ := doJSON(t, http.MethodPost, ts.URL+"/api/eval/actors", "", nil, map[string]any{
		"riders": 1, "restaurants": 1, "customers": 1,
		"near":           map[string]float64{"lat": 17.0000, "lng": 77.5000},
		"rider_capacity": 1,
	})
	if code != http.StatusCreated {
		t.Fatalf("eval actors = %d body=%s", code, raw)
	}
	var actors auth.EvalActorsResponse
	_ = json.Unmarshal(raw, &actors)
	rider, rest, cust := actors.Riders[0], actors.Restaurants[0], actors.Customers[0]

	cfg, _ := config.Load()
	signer, _ := auth.NewSigner(cfg.JWTSecret, time.Hour)
	adminTok, _ := signer.Sign(cust.ID, auth.RoleAdmin)

	t.Cleanup(func() {
		var riderUID, restUID string
		_ = db.Pool().QueryRow(ctx, `SELECT user_id FROM riders WHERE id = $1`, rider.ID).Scan(&riderUID)
		_ = db.Pool().QueryRow(ctx, `SELECT owner_id FROM restaurants WHERE id = $1`, rest.ID).Scan(&restUID)
		_ = db.Redis().ZRem(ctx, riders.GeoKey, rider.ID).Err()
		_ = db.Redis().Del(ctx, riders.AliveKey(rider.ID), riders.PosKey(rider.ID), riders.ActiveOrdersKey(rider.ID), riders.OwnerKey(rider.ID)).Err()
		_, _ = db.Pool().Exec(ctx, `DELETE FROM dispatch_offers WHERE order_id IN (SELECT id FROM orders WHERE customer_id = $1)`, cust.ID)
		_, _ = db.Pool().Exec(ctx, `DELETE FROM payments WHERE order_id IN (SELECT id FROM orders WHERE customer_id = $1)`, cust.ID)
		_, _ = db.Pool().Exec(ctx, `DELETE FROM order_status_history WHERE order_id IN (SELECT id FROM orders WHERE customer_id = $1)`, cust.ID)
		_, _ = db.Pool().Exec(ctx, `DELETE FROM order_items WHERE order_id IN (SELECT id FROM orders WHERE customer_id = $1)`, cust.ID)
		_, _ = db.Pool().Exec(ctx, `DELETE FROM orders WHERE customer_id = $1`, cust.ID)
		_, _ = db.Pool().Exec(ctx, `DELETE FROM idempotency_keys WHERE user_id = $1`, cust.ID)
		_, _ = db.Pool().Exec(ctx, `DELETE FROM menu_items WHERE restaurant_id = $1`, rest.ID)
		_, _ = db.Pool().Exec(ctx, `DELETE FROM restaurants WHERE id = $1`, rest.ID)
		_, _ = db.Pool().Exec(ctx, `DELETE FROM riders WHERE id = $1`, rider.ID)
		_, _ = db.Pool().Exec(ctx, `DELETE FROM users WHERE id = ANY($1::uuid[])`, []string{cust.ID, riderUID, restUID})
	})

	_, raw, _ = doJSON(t, http.MethodGet, ts.URL+"/api/restaurants/"+rest.ID+"/menu", "", nil, nil)
	var menu struct{ Items []orders.MenuItem `json:"items"` }
	_ = json.Unmarshal(raw, &menu)

	idemKey := fmt.Sprintf("fsm-idem-%d", time.Now().UnixNano())
	orderReq := map[string]any{
		"restaurant_id":    rest.ID,
		"delivery_lat":     17.005,
		"delivery_lng":     77.505,
		"delivery_address": "1 One-Way Lane",
		"items":            []map[string]any{{"menu_item_id": menu.Items[0].ID, "quantity": 2}},
	}
	code, raw, _ = doJSON(t, http.MethodPost, ts.URL+"/api/orders", cust.Token, map[string]string{"Idempotency-Key": idemKey}, orderReq)
	if code != http.StatusCreated {
		t.Fatalf("create order = %d body=%s", code, raw)
	}
	assertOrderTotalField := func(label string, b []byte) string {
		var m map[string]any
		if err := json.Unmarshal(b, &m); err != nil {
			t.Fatalf("%s decode: %v", label, err)
		}
		if m["total"] == nil || m["total_paise"] == nil || m["total"] != m["total_paise"] {
			t.Fatalf("%s missing or mismatched total: total=%v total_paise=%v", label, m["total"], m["total_paise"])
		}
		return m["id"].(string)
	}
	orderID := assertOrderTotalField("create", raw)

	// Replay returns identical total & total_paise.
	code, raw, _ = doJSON(t, http.MethodPost, ts.URL+"/api/orders", cust.Token, map[string]string{"Idempotency-Key": idemKey}, orderReq)
	if code != http.StatusCreated {
		t.Fatalf("replay order = %d body=%s", code, raw)
	}
	assertOrderTotalField("replay", raw)

	expectConflict := func(stage, token, to string) {
		t.Helper()
		st, body, _ := doJSON(t, http.MethodPost, ts.URL+"/api/orders/"+orderID+"/status", token, nil, map[string]string{"status": to})
		if st != http.StatusConflict {
			t.Fatalf("stage=%s illegal ->%s got %d, want 409 (body=%s)", stage, to, st, body)
		}
	}

	// PENDING_PAYMENT: cannot skip to READY/ACCEPTED/DELIVERED.
	expectConflict("PENDING_PAYMENT", adminTok, orders.StatusAccepted)
	expectConflict("PENDING_PAYMENT", adminTok, orders.StatusReady)
	expectConflict("PENDING_PAYMENT", adminTok, orders.StatusDelivered)

	// Admin moves PENDING_PAYMENT -> PLACED; unpaid accept MUST fail with 409 PAYMENT_REQUIRED.
	if st, body, _ := doJSON(t, http.MethodPost, ts.URL+"/api/orders/"+orderID+"/status", adminTok, nil, map[string]string{"status": orders.StatusPlaced}); st != http.StatusOK {
		t.Fatalf("PENDING_PAYMENT->PLACED = %d body=%s", st, body)
	}
	expectConflict("PLACED_UNPAID", rest.Token, orders.StatusAccepted)
	expectConflict("PLACED", rest.Token, orders.StatusPickedUp)

	// Settle payment -> PLACED -> ACCEPTED -> READY.
	_, _ = db.Pool().Exec(ctx, `UPDATE payments SET status = 'SUCCEEDED', updated_at = NOW() WHERE order_id = $1`, orderID)
	if st, body, _ := doJSON(t, http.MethodPost, ts.URL+"/api/orders/"+orderID+"/status", rest.Token, nil, map[string]string{"status": orders.StatusAccepted}); st != http.StatusOK {
		t.Fatalf("PLACED->ACCEPTED = %d body=%s", st, body)
	}
	expectConflict("ACCEPTED", rest.Token, orders.StatusAccepted)
	expectConflict("ACCEPTED", adminTok, orders.StatusPlaced)
	expectConflict("ACCEPTED", adminTok, orders.StatusDelivered)

	if st, body, _ := doJSON(t, http.MethodPost, ts.URL+"/api/orders/"+orderID+"/status", rest.Token, nil, map[string]string{"status": orders.StatusReady}); st != http.StatusOK {
		t.Fatalf("ACCEPTED->READY = %d body=%s", st, body)
	}
	expectConflict("READY", rest.Token, orders.StatusReady)
	expectConflict("READY", rest.Token, orders.StatusAccepted)
	expectConflict("READY_RESERVED", adminTok, orders.StatusAssigned) // must go through offer accept!

	// Assign through atomic offer accept.
	var offerID string
	if err := db.Pool().QueryRow(ctx, `
		INSERT INTO dispatch_offers (order_id, rider_id, attempt_number, status, offered_at, expires_at)
		VALUES ($1, $2, 1, 'PENDING', NOW(), NOW() + INTERVAL '30 seconds')
		RETURNING id`, orderID, rider.ID).Scan(&offerID); err != nil {
		t.Fatalf("seed offer: %v", err)
	}
	if st, body, _ := doJSON(t, http.MethodPost, fmt.Sprintf("%s/api/riders/%s/offers/%s/accept", ts.URL, rider.ID, offerID), rider.Token, nil, nil); st != http.StatusOK {
		t.Fatalf("accept offer = %d body=%s", st, body)
	}
	expectConflict("ASSIGNED", adminTok, orders.StatusReady)
	expectConflict("ASSIGNED", rider.Token, orders.StatusDelivered)

	if st, body, _ := doJSON(t, http.MethodPost, ts.URL+"/api/orders/"+orderID+"/status", rider.Token, nil, map[string]string{"status": orders.StatusPickedUp}); st != http.StatusOK {
		t.Fatalf("ASSIGNED->PICKED_UP = %d body=%s", st, body)
	}
	expectConflict("PICKED_UP", adminTok, orders.StatusAssigned)
	expectConflict("PICKED_UP", rider.Token, orders.StatusPickedUp)

	if st, body, _ := doJSON(t, http.MethodPost, ts.URL+"/api/orders/"+orderID+"/status", rider.Token, nil, map[string]string{"status": orders.StatusDelivered}); st != http.StatusOK {
		t.Fatalf("PICKED_UP->DELIVERED = %d body=%s", st, body)
	}
	// Terminal DELIVERED locks out all further transitions.
	expectConflict("DELIVERED", adminTok, orders.StatusPickedUp)
	expectConflict("DELIVERED", adminTok, orders.StatusCancelled)
	expectConflict("DELIVERED", adminTok, orders.StatusPlaced)

	// History must contain strictly the 7 legal hops (zero rejected mutations).
	var histCount int
	if err := db.Pool().QueryRow(ctx, `SELECT COUNT(*) FROM order_status_history WHERE order_id = $1`, orderID).Scan(&histCount); err != nil {
		t.Fatalf("count history: %v", err)
	}
	if histCount != 7 {
		t.Fatalf("history count = %d, want 7 (PENDING_PAYMENT, PLACED, ACCEPTED, READY, ASSIGNED, PICKED_UP, DELIVERED)", histCount)
	}
}

func TestConcurrentPickedUpToDeliveredDecrementsOnceIntegration(t *testing.T) {
	db, ts := setupTestEnv(t)
	ctx := context.Background()

	code, raw, _ := doJSON(t, http.MethodPost, ts.URL+"/api/eval/actors", "", nil, map[string]any{
		"riders": 1, "restaurants": 1, "customers": 1,
		"near":           map[string]float64{"lat": 17.1000, "lng": 77.5000},
		"rider_capacity": 1,
	})
	if code != http.StatusCreated {
		t.Fatalf("eval actors = %d body=%s", code, raw)
	}
	var actors auth.EvalActorsResponse
	_ = json.Unmarshal(raw, &actors)
	rider, rest, cust := actors.Riders[0], actors.Restaurants[0], actors.Customers[0]

	t.Cleanup(func() {
		var riderUID, restUID string
		_ = db.Pool().QueryRow(ctx, `SELECT user_id FROM riders WHERE id = $1`, rider.ID).Scan(&riderUID)
		_ = db.Pool().QueryRow(ctx, `SELECT owner_id FROM restaurants WHERE id = $1`, rest.ID).Scan(&restUID)
		_ = db.Redis().ZRem(ctx, riders.GeoKey, rider.ID).Err()
		_ = db.Redis().Del(ctx, riders.AliveKey(rider.ID), riders.PosKey(rider.ID), riders.ActiveOrdersKey(rider.ID), riders.OwnerKey(rider.ID)).Err()
		_, _ = db.Pool().Exec(ctx, `DELETE FROM dispatch_offers WHERE order_id IN (SELECT id FROM orders WHERE customer_id = $1)`, cust.ID)
		_, _ = db.Pool().Exec(ctx, `DELETE FROM payments WHERE order_id IN (SELECT id FROM orders WHERE customer_id = $1)`, cust.ID)
		_, _ = db.Pool().Exec(ctx, `DELETE FROM order_status_history WHERE order_id IN (SELECT id FROM orders WHERE customer_id = $1)`, cust.ID)
		_, _ = db.Pool().Exec(ctx, `DELETE FROM order_items WHERE order_id IN (SELECT id FROM orders WHERE customer_id = $1)`, cust.ID)
		_, _ = db.Pool().Exec(ctx, `DELETE FROM orders WHERE customer_id = $1`, cust.ID)
		_, _ = db.Pool().Exec(ctx, `DELETE FROM idempotency_keys WHERE user_id = $1`, cust.ID)
		_, _ = db.Pool().Exec(ctx, `DELETE FROM menu_items WHERE restaurant_id = $1`, rest.ID)
		_, _ = db.Pool().Exec(ctx, `DELETE FROM restaurants WHERE id = $1`, rest.ID)
		_, _ = db.Pool().Exec(ctx, `DELETE FROM riders WHERE id = $1`, rider.ID)
		_, _ = db.Pool().Exec(ctx, `DELETE FROM users WHERE id = ANY($1::uuid[])`, []string{cust.ID, riderUID, restUID})
	})

	_, raw, _ = doJSON(t, http.MethodGet, ts.URL+"/api/restaurants/"+rest.ID+"/menu", "", nil, nil)
	var menu struct{ Items []orders.MenuItem `json:"items"` }
	_ = json.Unmarshal(raw, &menu)

	_, raw, _ = doJSON(t, http.MethodPost, ts.URL+"/api/orders", cust.Token,
		map[string]string{"Idempotency-Key": fmt.Sprintf("del-race-%d", time.Now().UnixNano())},
		map[string]any{
			"restaurant_id":    rest.ID,
			"delivery_lat":     17.105,
			"delivery_lng":     77.505,
			"delivery_address": "10 Race Way",
			"items":            []map[string]any{{"menu_item_id": menu.Items[0].ID, "quantity": 1}},
		})
	var ord orders.Order
	_ = json.Unmarshal(raw, &ord)
	_, _ = db.Pool().Exec(ctx, `UPDATE orders SET status = 'PLACED', placed_at = NOW() WHERE id = $1`, ord.ID)
	_, _ = db.Pool().Exec(ctx, `UPDATE payments SET status = 'SUCCEEDED', updated_at = NOW() WHERE order_id = $1`, ord.ID)
	doJSON(t, http.MethodPost, ts.URL+"/api/orders/"+ord.ID+"/status", rest.Token, nil, map[string]string{"status": orders.StatusAccepted})
	doJSON(t, http.MethodPost, ts.URL+"/api/orders/"+ord.ID+"/status", rest.Token, nil, map[string]string{"status": orders.StatusReady})

	var offerID string
	_ = db.Pool().QueryRow(ctx, `
		INSERT INTO dispatch_offers (order_id, rider_id, attempt_number, status, offered_at, expires_at)
		VALUES ($1, $2, 1, 'PENDING', NOW(), NOW() + INTERVAL '30 seconds') RETURNING id`, ord.ID, rider.ID).Scan(&offerID)
	doJSON(t, http.MethodPost, fmt.Sprintf("%s/api/riders/%s/offers/%s/accept", ts.URL, rider.ID, offerID), rider.Token, nil, nil)
	doJSON(t, http.MethodPost, ts.URL+"/api/orders/"+ord.ID+"/status", rider.Token, nil, map[string]string{"status": orders.StatusPickedUp})

	const racers = 10
	codes := make([]int, racers)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < racers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			st, _, _ := doJSON(t, http.MethodPost, ts.URL+"/api/orders/"+ord.ID+"/status", rider.Token, nil, map[string]string{"status": orders.StatusDelivered})
			codes[idx] = st
		}(i)
	}
	close(start)
	wg.Wait()

	var okCount, conflictCount int
	for _, st := range codes {
		switch st {
		case http.StatusOK:
			okCount++
		case http.StatusConflict:
			conflictCount++
		default:
			t.Fatalf("unexpected status %d", st)
		}
	}
	if okCount != 1 || conflictCount != racers-1 {
		t.Fatalf("got %d x 200 and %d x 409, want 1 x 200 and %d x 409", okCount, conflictCount, racers-1)
	}

	var activeOrders, deliveredHist int
	var riderStatus string
	_ = db.Pool().QueryRow(ctx, `SELECT active_orders, status FROM riders WHERE id = $1`, rider.ID).Scan(&activeOrders, &riderStatus)
	_ = db.Pool().QueryRow(ctx, `SELECT COUNT(*) FROM order_status_history WHERE order_id = $1 AND to_status = 'DELIVERED'`, ord.ID).Scan(&deliveredHist)
	if activeOrders != 0 || riderStatus != riders.StatusAvailable || deliveredHist != 1 {
		t.Fatalf("after race: active=%d status=%s deliveredHist=%d; want 0, AVAILABLE, 1", activeOrders, riderStatus, deliveredHist)
	}
}

func TestConcurrentWebhookReplayVsManualAcceptIntegration(t *testing.T) {
	db, ts := setupTestEnv(t)
	ctx := context.Background()
	cfg, _ := config.Load()

	code, raw, _ := doJSON(t, http.MethodPost, ts.URL+"/api/eval/actors", "", nil, map[string]any{
		"riders": 1, "restaurants": 1, "customers": 1,
		"near":           map[string]float64{"lat": 17.2000, "lng": 77.5000},
		"rider_capacity": 1,
	})
	if code != http.StatusCreated {
		t.Fatalf("eval actors = %d body=%s", code, raw)
	}
	var actors auth.EvalActorsResponse
	_ = json.Unmarshal(raw, &actors)
	rider, rest, cust := actors.Riders[0], actors.Restaurants[0], actors.Customers[0]

	eventID := fmt.Sprintf("evt_race_%d", time.Now().UnixNano())
	t.Cleanup(func() {
		var riderUID, restUID string
		_ = db.Pool().QueryRow(ctx, `SELECT user_id FROM riders WHERE id = $1`, rider.ID).Scan(&riderUID)
		_ = db.Pool().QueryRow(ctx, `SELECT owner_id FROM restaurants WHERE id = $1`, rest.ID).Scan(&restUID)
		_ = db.Redis().ZRem(ctx, riders.GeoKey, rider.ID).Err()
		_ = db.Redis().Del(ctx, riders.AliveKey(rider.ID), riders.PosKey(rider.ID), riders.ActiveOrdersKey(rider.ID), riders.OwnerKey(rider.ID)).Err()
		_, _ = db.Pool().Exec(ctx, `DELETE FROM processed_webhooks WHERE event_id = $1`, eventID)
		_, _ = db.Pool().Exec(ctx, `DELETE FROM payments WHERE order_id IN (SELECT id FROM orders WHERE customer_id = $1)`, cust.ID)
		_, _ = db.Pool().Exec(ctx, `DELETE FROM order_status_history WHERE order_id IN (SELECT id FROM orders WHERE customer_id = $1)`, cust.ID)
		_, _ = db.Pool().Exec(ctx, `DELETE FROM order_items WHERE order_id IN (SELECT id FROM orders WHERE customer_id = $1)`, cust.ID)
		_, _ = db.Pool().Exec(ctx, `DELETE FROM orders WHERE customer_id = $1`, cust.ID)
		_, _ = db.Pool().Exec(ctx, `DELETE FROM idempotency_keys WHERE user_id = $1`, cust.ID)
		_, _ = db.Pool().Exec(ctx, `DELETE FROM menu_items WHERE restaurant_id = $1`, rest.ID)
		_, _ = db.Pool().Exec(ctx, `DELETE FROM restaurants WHERE id = $1`, rest.ID)
		_, _ = db.Pool().Exec(ctx, `DELETE FROM riders WHERE id = $1`, rider.ID)
		_, _ = db.Pool().Exec(ctx, `DELETE FROM users WHERE id = ANY($1::uuid[])`, []string{cust.ID, riderUID, restUID})
	})

	_, raw, _ = doJSON(t, http.MethodGet, ts.URL+"/api/restaurants/"+rest.ID+"/menu", "", nil, nil)
	var menu struct{ Items []orders.MenuItem `json:"items"` }
	_ = json.Unmarshal(raw, &menu)

	_, raw, _ = doJSON(t, http.MethodPost, ts.URL+"/api/orders", cust.Token,
		map[string]string{"Idempotency-Key": fmt.Sprintf("wh-race-%d", time.Now().UnixNano())},
		map[string]any{
			"restaurant_id":    rest.ID,
			"delivery_lat":     17.205,
			"delivery_lng":     77.505,
			"delivery_address": "10 Webhook Ave",
			"items":            []map[string]any{{"menu_item_id": menu.Items[0].ID, "quantity": 1}},
		})
	var ord orders.Order
	_ = json.Unmarshal(raw, &ord)
	// Start at PLACED with PENDING payment so both webhook and manual accept race on payments -> orders.
	_, _ = db.Pool().Exec(ctx, `UPDATE orders SET status = 'PLACED', placed_at = NOW() WHERE id = $1`, ord.ID)

	webhookRaw, _ := json.Marshal(map[string]any{
		"id":   eventID,
		"type": "payment.succeeded",
		"data": map[string]any{"order_id": ord.ID, "amount": ord.TotalPaise},
	})
	sig := signWebhook(cfg.WebhookSecret, time.Now().UTC().Unix(), webhookRaw)

	const n = 5
	whCodes := make([]int, n)
	accCodes := make([]int, n)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(2)
		go func(idx int) {
			defer wg.Done()
			<-start
			req, _ := http.NewRequest(http.MethodPost, ts.URL+"/api/payments/webhook", bytes.NewReader(webhookRaw))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Signature", sig)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				whCodes[idx] = -1
				return
			}
			_, _ = io.ReadAll(resp.Body)
			resp.Body.Close()
			whCodes[idx] = resp.StatusCode
		}(i)
		go func(idx int) {
			defer wg.Done()
			<-start
			st, _, _ := doJSON(t, http.MethodPost, ts.URL+"/api/orders/"+ord.ID+"/status", rest.Token, nil, map[string]string{"status": orders.StatusAccepted})
			accCodes[idx] = st
		}(i)
	}
	close(start)
	wg.Wait()

	for i, st := range whCodes {
		if st == http.StatusInternalServerError || st == -1 {
			t.Fatalf("webhook[%d] failed with status %d", i, st)
		}
	}
	for i, st := range accCodes {
		if st != http.StatusOK && st != http.StatusConflict {
			t.Fatalf("manual accept[%d] unexpected status %d", i, st)
		}
	}

	var payStatus, ordStatus string
	var whCount, accHist int
	_ = db.Pool().QueryRow(ctx, `SELECT status FROM payments WHERE order_id = $1`, ord.ID).Scan(&payStatus)
	_ = db.Pool().QueryRow(ctx, `SELECT status FROM orders WHERE id = $1`, ord.ID).Scan(&ordStatus)
	_ = db.Pool().QueryRow(ctx, `SELECT COUNT(*) FROM processed_webhooks WHERE event_id = $1`, eventID).Scan(&whCount)
	_ = db.Pool().QueryRow(ctx, `SELECT COUNT(*) FROM order_status_history WHERE order_id = $1 AND to_status = 'ACCEPTED'`, ord.ID).Scan(&accHist)

	if payStatus != "SUCCEEDED" || ordStatus != orders.StatusAccepted || whCount != 1 || accHist != 1 {
		t.Fatalf("inconsistent state: pay=%s ord=%s whCount=%d accHist=%d; want SUCCEEDED, ACCEPTED, 1, 1",
			payStatus, ordStatus, whCount, accHist)
	}
}
