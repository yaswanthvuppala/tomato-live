//go:build integration

package tracking_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/joho/godotenv"

	"tomato-live/internal/auth"
	"tomato-live/internal/config"
	"tomato-live/internal/database"
	"tomato-live/internal/dispatch"
	"tomato-live/internal/orders"
	"tomato-live/internal/riders"
	"tomato-live/internal/server"
	"tomato-live/internal/tracking"
)

func readNextSSEEvent(r *bufio.Reader) (eventType, data string, err error) {
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return "", "", err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			if eventType != "" || data != "" {
				return eventType, data, nil
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue // keepalive comment
		}
		if after, ok := strings.CutPrefix(line, "event: "); ok {
			eventType = after
		} else if after, ok := strings.CutPrefix(line, "data: "); ok {
			data = after
		}
	}
}

func doJSON(t *testing.T, method, url, token string, headers map[string]string, body any) (int, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal: %v", err)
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
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return resp.StatusCode, data
}

func TestSSETrackingSnapshotLiveUpdateAndDisconnectIntegration(t *testing.T) {
	if err := godotenv.Load("../../.env"); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("load root .env: %v", err)
	}
	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	cfg.EnableEvalHooks = true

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
	// Provision actors in an isolated coordinate zone (>50km from other packages).
	code, raw := doJSON(t, http.MethodPost, ts.URL+"/api/eval/actors", "", nil, map[string]any{
		"riders":         1,
		"restaurants":    1,
		"customers":      2,
		"near":           map[string]float64{"lat": 16.0000, "lng": 77.5000},
		"rider_capacity": 2,
	})
	if code != http.StatusCreated {
		t.Fatalf("eval actors = %d body=%s", code, raw)
	}
	var actors auth.EvalActorsResponse
	if err := json.Unmarshal(raw, &actors); err != nil {
		t.Fatalf("decode actors: %v", err)
	}
	rider, rest, cust1, cust2 := actors.Riders[0], actors.Restaurants[0], actors.Customers[0], actors.Customers[1]

	var orderID string
	t.Cleanup(func() {
		pool := db.Pool()
		rdb := db.Redis()
		var restOwnerID, riderUserID string
		_ = pool.QueryRow(ctx, `SELECT owner_id FROM restaurants WHERE id = $1`, rest.ID).Scan(&restOwnerID)
		_ = pool.QueryRow(ctx, `SELECT user_id FROM riders WHERE id = $1`, rider.ID).Scan(&riderUserID)

		if orderID != "" {
			_ = rdb.LRem(ctx, dispatch.QueueKey, 0, orderID).Err()
			_ = rdb.ZRem(ctx, dispatch.RetryKey, orderID).Err()
			_, _ = pool.Exec(ctx, `DELETE FROM dispatch_offers WHERE order_id = $1`, orderID)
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
		_ = rdb.Del(ctx, riders.AliveKey(rider.ID), riders.PosKey(rider.ID), riders.ActiveOrdersKey(rider.ID), riders.OwnerKey(rider.ID), tracking.ActiveOrdersWarmKey(rider.ID)).Err()
		userIDs := []string{cust1.ID, cust2.ID}
		if restOwnerID != "" {
			userIDs = append(userIDs, restOwnerID)
		}
		if riderUserID != "" {
			userIDs = append(userIDs, riderUserID)
		}
		_, _ = pool.Exec(ctx, `DELETE FROM users WHERE id = ANY($1::uuid[])`, userIDs)
	})

	// Place order and move to ASSIGNED via real dispatch flow.
	code, raw = doJSON(t, http.MethodGet, ts.URL+"/api/restaurants/"+rest.ID+"/menu", "", nil, nil)
	if code != http.StatusOK {
		t.Fatalf("GET menu = %d body=%s", code, raw)
	}
	var menu struct {
		Items []orders.MenuItem `json:"items"`
	}
	_ = json.Unmarshal(raw, &menu)

	code, raw = doJSON(t, http.MethodPost, ts.URL+"/api/orders", cust1.Token, map[string]string{
		"Idempotency-Key": fmt.Sprintf("sse-idem-%d", time.Now().UnixNano()),
	}, map[string]any{
		"restaurant_id":    rest.ID,
		"delivery_lat":     16.0100,
		"delivery_lng":     77.5100,
		"delivery_address": "1 Tracking Way",
		"items":            []map[string]any{{"menu_item_id": menu.Items[0].ID, "quantity": 1}},
	})
	if code != http.StatusCreated {
		t.Fatalf("create order = %d body=%s", code, raw)
	}
	var ord orders.Order
	_ = json.Unmarshal(raw, &ord)
	orderID = ord.ID

	_, _ = db.Pool().Exec(ctx, `UPDATE orders SET status = 'PLACED', placed_at = NOW() WHERE id = $1`, orderID)
	_, _ = db.Pool().Exec(ctx, `UPDATE payments SET status = 'SUCCEEDED', updated_at = NOW() WHERE order_id = $1`, orderID)
	doJSON(t, http.MethodPost, ts.URL+"/api/orders/"+orderID+"/status", rest.Token, nil, map[string]string{"status": orders.StatusAccepted})
	doJSON(t, http.MethodPost, ts.URL+"/api/orders/"+orderID+"/status", rest.Token, nil, map[string]string{"status": orders.StatusReady})
	_ = db.Redis().LRem(ctx, dispatch.QueueKey, 0, orderID).Err()
	if err := app.DispatchWorker.DispatchOnce(ctx, orderID); err != nil {
		t.Fatalf("DispatchOnce: %v", err)
	}

	var offerID string
	if err := db.Pool().QueryRow(ctx, `SELECT id FROM dispatch_offers WHERE order_id = $1 AND status = 'PENDING'`, orderID).Scan(&offerID); err != nil {
		t.Fatalf("query offer: %v", err)
	}
	code, raw = doJSON(t, http.MethodPost, fmt.Sprintf("%s/api/riders/%s/offers/%s/accept", ts.URL, rider.ID, offerID), rider.Token, nil, nil)
	if code != http.StatusOK {
		t.Fatalf("accept offer = %d body=%s", code, raw)
	}

	// Unauthorized customer gets 403 JSON before SSE headers.
	code, _ = doJSON(t, http.MethodGet, ts.URL+"/api/orders/"+orderID+"/track", cust2.Token, nil, nil)
	if code != http.StatusForbidden {
		t.Fatalf("unauthorized SSE status = %d, want 403", code)
	}

	// Authorized customer opens SSE stream.
	streamCtx, cancelStream := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(streamCtx, http.MethodGet, ts.URL+"/api/orders/"+orderID+"/track", nil)
	req.Header.Set("Authorization", "Bearer "+cust1.Token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("open SSE stream: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("SSE status = %d, want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("Content-Type = %q, want text/event-stream", ct)
	}

	reader := bufio.NewReader(resp.Body)

	// 1. Expect initial snapshot event with rider coordinates and ETA.
	evType, evData, err := readNextSSEEvent(reader)
	if err != nil {
		t.Fatalf("read snapshot event: %v", err)
	}
	if evType != "snapshot" {
		t.Fatalf("first event = %q, want snapshot (data=%s)", evType, evData)
	}
	var snap tracking.TrackingEvent
	if err := json.Unmarshal([]byte(evData), &snap); err != nil {
		t.Fatalf("unmarshal snapshot: %v", err)
	}
	if snap.OrderID != orderID || snap.Status != "ASSIGNED" || snap.Lat == nil || snap.ETASeconds == nil {
		t.Fatalf("unexpected snapshot: %+v", snap)
	}

	// 2. Send a live rider GPS ping -> expect live "update" event over SSE.
	newLat, newLng := 16.0020, 77.5020
	code, raw = doJSON(t, http.MethodPost, ts.URL+"/api/riders/"+rider.ID+"/location", rider.Token, nil, map[string]float64{
		"lat": newLat, "lng": newLng,
	})
	if code != http.StatusOK {
		t.Fatalf("rider location ping = %d body=%s", code, raw)
	}

	type sseMsg struct {
		evType string
		data   string
		err    error
	}
	msgCh := make(chan sseMsg, 1)
	go func() {
		et, ed, rerr := readNextSSEEvent(reader)
		msgCh <- sseMsg{evType: et, data: ed, err: rerr}
	}()

	select {
	case msg := <-msgCh:
		if msg.err != nil {
			t.Fatalf("read update event: %v", msg.err)
		}
		if msg.evType != "update" {
			t.Fatalf("second event = %q, want update", msg.evType)
		}
		var upd tracking.TrackingEvent
		if err := json.Unmarshal([]byte(msg.data), &upd); err != nil {
			t.Fatalf("unmarshal update: %v", err)
		}
		if upd.Lat == nil || *upd.Lat != newLat || upd.Lng == nil || *upd.Lng != newLng || upd.DistanceKm == nil || upd.ETASeconds == nil {
			t.Fatalf("unexpected update event: %+v", upd)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for live SSE update event")
	}

	// 3. Disconnect client and confirm Redis Pub/Sub subscriber count returns to 0 cleanly.
	cancelStream()
	_ = resp.Body.Close()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		subs, err := db.Redis().PubSubNumSub(ctx, tracking.Channel(orderID)).Result()
		if err == nil && subs[tracking.Channel(orderID)] == 0 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	subs, _ := db.Redis().PubSubNumSub(ctx, tracking.Channel(orderID)).Result()
	t.Fatalf("expected 0 Redis subscribers after client disconnect, got %d", subs[tracking.Channel(orderID)])
}
