//go:build integration

package payments_test

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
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
	"tomato-live/internal/payments"
	"tomato-live/internal/riders"
	"tomato-live/internal/server"
	"tomato-live/internal/tracking"
)

func signWebhook(secret string, ts int64, rawBody []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(fmt.Sprintf("%d.", ts)))
	_, _ = mac.Write(rawBody)
	return fmt.Sprintf("t=%d,v1=%s", ts, hex.EncodeToString(mac.Sum(nil)))
}

func doRawPost(t *testing.T, url, sig string, rawBody []byte) (int, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(rawBody))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if sig != "" {
		req.Header.Set("X-Signature", sig)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return resp.StatusCode, data
}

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

func TestPaymentWebhookIntegration(t *testing.T) {
	if err := godotenv.Load("../../.env"); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("load root .env: %v", err)
	}
	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	cfg.EnableEvalHooks = true
	const testSecret = "whsec_aiopen_r2_test"
	cfg.WebhookSecret = testSecret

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
		"riders": 1, "restaurants": 1, "customers": 1,
		"near": map[string]float64{"lat": 16.5000, "lng": 77.5000},
	})
	if code != http.StatusCreated {
		t.Fatalf("eval actors = %d body=%s", code, raw)
	}
	var actors auth.EvalActorsResponse
	_ = json.Unmarshal(raw, &actors)
	rider, rest, cust := actors.Riders[0], actors.Restaurants[0], actors.Customers[0]

	var orderIDs []string
	var eventIDs []string
	t.Cleanup(func() {
		pool := db.Pool()
		rdb := db.Redis()
		var restOwnerID, riderUserID string
		_ = pool.QueryRow(ctx, `SELECT owner_id FROM restaurants WHERE id = $1`, rest.ID).Scan(&restOwnerID)
		_ = pool.QueryRow(ctx, `SELECT user_id FROM riders WHERE id = $1`, rider.ID).Scan(&riderUserID)

		if len(eventIDs) > 0 {
			_, _ = pool.Exec(ctx, `DELETE FROM processed_webhooks WHERE event_id = ANY($1::text[])`, eventIDs)
		}
		if len(orderIDs) > 0 {
			_, _ = pool.Exec(ctx, `DELETE FROM payments WHERE order_id = ANY($1::uuid[])`, orderIDs)
			_, _ = pool.Exec(ctx, `DELETE FROM order_status_history WHERE order_id = ANY($1::uuid[])`, orderIDs)
			_, _ = pool.Exec(ctx, `DELETE FROM order_items WHERE order_id = ANY($1::uuid[])`, orderIDs)
			_, _ = pool.Exec(ctx, `DELETE FROM orders WHERE id = ANY($1::uuid[])`, orderIDs)
		}
		_, _ = pool.Exec(ctx, `DELETE FROM idempotency_keys WHERE user_id = $1`, cust.ID)
		_, _ = pool.Exec(ctx, `DELETE FROM menu_items WHERE restaurant_id = $1`, rest.ID)
		_, _ = pool.Exec(ctx, `DELETE FROM restaurants WHERE id = $1`, rest.ID)
		_, _ = pool.Exec(ctx, `DELETE FROM riders WHERE id = $1`, rider.ID)
		_ = rdb.ZRem(ctx, riders.GeoKey, rider.ID).Err()
		_ = rdb.Del(ctx, riders.AliveKey(rider.ID), riders.PosKey(rider.ID), riders.ActiveOrdersKey(rider.ID), riders.OwnerKey(rider.ID)).Err()
		userIDs := []string{cust.ID}
		if restOwnerID != "" {
			userIDs = append(userIDs, restOwnerID)
		}
		if riderUserID != "" {
			userIDs = append(userIDs, riderUserID)
		}
		_, _ = pool.Exec(ctx, `DELETE FROM users WHERE id = ANY($1::uuid[])`, userIDs)
	})

	createOrder := func() orders.Order {
		code, raw := doJSON(t, http.MethodGet, ts.URL+"/api/restaurants/"+rest.ID+"/menu", "", nil, nil)
		if code != http.StatusOK {
			t.Fatalf("GET menu = %d", code)
		}
		var menu struct {
			Items []orders.MenuItem `json:"items"`
		}
		_ = json.Unmarshal(raw, &menu)
		code, raw = doJSON(t, http.MethodPost, ts.URL+"/api/orders", cust.Token, map[string]string{
			"Idempotency-Key": fmt.Sprintf("pay-idem-%d", time.Now().UnixNano()),
		}, map[string]any{
			"restaurant_id": rest.ID, "delivery_lat": 16.505, "delivery_lng": 77.505,
			"delivery_address": "10 Payment St",
			"items":            []map[string]any{{"menu_item_id": menu.Items[0].ID, "quantity": 2}},
		})
		if code != http.StatusCreated {
			t.Fatalf("create order = %d body=%s", code, raw)
		}
		var ord orders.Order
		_ = json.Unmarshal(raw, &ord)
		orderIDs = append(orderIDs, ord.ID)
		return ord
	}

	ord1 := createOrder()
	nowUnix := time.Now().Unix()
	evtOK := fmt.Sprintf("evt_ok_%d", time.Now().UnixNano())
	eventIDs = append(eventIDs, evtOK)

	validBody := []byte(fmt.Sprintf(`{"id":"%s","type":"payment.succeeded","data":{"order_id":"%s","amount":%d}}`,
		evtOK, ord1.ID, ord1.TotalPaise))

	// 1. Tampered body (extra whitespace) -> 401.
	sigValid := signWebhook(testSecret, nowUnix, validBody)
	code, _ = doRawPost(t, ts.URL+"/api/payments/webhook", sigValid, append(append([]byte(nil), validBody...), ' '))
	if code != http.StatusUnauthorized {
		t.Fatalf("tampered whitespace status = %d, want 401", code)
	}

	// 2. Expired timestamp -> 401.
	sigExpired := signWebhook(testSecret, nowUnix-360, validBody)
	code, _ = doRawPost(t, ts.URL+"/api/payments/webhook", sigExpired, validBody)
	if code != http.StatusUnauthorized {
		t.Fatalf("expired timestamp status = %d, want 401", code)
	}

	// 3. Mismatched data.amount -> 422 without updating order.
	evtBadAmt := fmt.Sprintf("evt_amt_%d", time.Now().UnixNano())
	eventIDs = append(eventIDs, evtBadAmt)
	badAmtBody := []byte(fmt.Sprintf(`{"id":"%s","type":"payment.succeeded","data":{"order_id":"%s","amount":%d}}`,
		evtBadAmt, ord1.ID, ord1.TotalPaise-1))
	code, raw = doRawPost(t, ts.URL+"/api/payments/webhook", signWebhook(testSecret, nowUnix, badAmtBody), badAmtBody)
	if code != http.StatusUnprocessableEntity {
		t.Fatalf("mismatched amount status = %d, want 422 (body=%s)", code, raw)
	}
	var stAfterBad string
	_ = db.Pool().QueryRow(ctx, `SELECT status FROM orders WHERE id = $1`, ord1.ID).Scan(&stAfterBad)
	if stAfterBad != orders.StatusPendingPayment {
		t.Fatalf("order status mutated after mismatched amount: %s", stAfterBad)
	}

	// Subscribe to order:track:<order_id> to assert ACCEPTED event is published after commit.
	pubsub, err := app.TrackingSvc.Subscribe(ctx, ord1.ID)
	if err != nil {
		t.Fatalf("subscribe tracking channel: %v", err)
	}
	defer pubsub.Close()

	// 4. Valid payment.succeeded -> 200 & order transitions to ACCEPTED & Redis event published.
	code, raw = doRawPost(t, ts.URL+"/api/payments/webhook", sigValid, validBody)
	if code != http.StatusOK {
		t.Fatalf("valid webhook status = %d, body=%s", code, raw)
	}
	var ordStatus, payStatus string
	_ = db.Pool().QueryRow(ctx, `SELECT status FROM orders WHERE id = $1`, ord1.ID).Scan(&ordStatus)
	_ = db.Pool().QueryRow(ctx, `SELECT status FROM payments WHERE order_id = $1`, ord1.ID).Scan(&payStatus)
	if ordStatus != orders.StatusAccepted || payStatus != "SUCCEEDED" {
		t.Fatalf("after valid webhook: order=%s payment=%s, want ACCEPTED/SUCCEEDED", ordStatus, payStatus)
	}

	select {
	case msg := <-pubsub.Channel():
		var ev tracking.TrackingEvent
		if err := json.Unmarshal([]byte(msg.Payload), &ev); err != nil {
			t.Fatalf("unmarshal tracking event: %v", err)
		}
		if ev.OrderID != ord1.ID || ev.Status != "ACCEPTED" {
			t.Fatalf("unexpected tracking event: %+v", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for ACCEPTED tracking event on Redis Pub/Sub")
	}

	// 5. Replayed identical event id -> 200 duplicate_ignored with no double history row.
	code, raw = doRawPost(t, ts.URL+"/api/payments/webhook", sigValid, validBody)
	if code != http.StatusOK {
		t.Fatalf("replay webhook status = %d, body=%s", code, raw)
	}
	var replayRes payments.WebhookResult
	_ = json.Unmarshal(raw, &replayRes)
	if replayRes.Status != "duplicate_ignored" {
		t.Fatalf("replay status = %q, want duplicate_ignored", replayRes.Status)
	}
	var acceptedHist int
	_ = db.Pool().QueryRow(ctx, `SELECT COUNT(*) FROM order_status_history WHERE order_id = $1 AND to_status = 'ACCEPTED'`, ord1.ID).Scan(&acceptedHist)
	if acceptedHist != 1 {
		t.Fatalf("ACCEPTED history rows = %d, want 1", acceptedHist)
	}

	// 6. payment.failed on a fresh order -> payments=FAILED, order stays PENDING_PAYMENT.
	ord2 := createOrder()
	evtFail := fmt.Sprintf("evt_fail_%d", time.Now().UnixNano())
	eventIDs = append(eventIDs, evtFail)
	failBody := []byte(fmt.Sprintf(`{"id":"%s","type":"payment.failed","data":{"order_id":"%s","amount":%d}}`,
		evtFail, ord2.ID, ord2.TotalPaise))
	code, raw = doRawPost(t, ts.URL+"/api/payments/webhook", signWebhook(testSecret, nowUnix, failBody), failBody)
	if code != http.StatusOK {
		t.Fatalf("payment.failed status = %d, body=%s", code, raw)
	}
	var ord2Status, pay2Status string
	_ = db.Pool().QueryRow(ctx, `SELECT status FROM orders WHERE id = $1`, ord2.ID).Scan(&ord2Status)
	_ = db.Pool().QueryRow(ctx, `SELECT status FROM payments WHERE order_id = $1`, ord2.ID).Scan(&pay2Status)
	if ord2Status != orders.StatusPendingPayment || pay2Status != "FAILED" {
		t.Fatalf("after payment.failed: order=%s payment=%s, want PENDING_PAYMENT/FAILED", ord2Status, pay2Status)
	}
}
