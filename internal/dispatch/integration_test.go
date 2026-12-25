//go:build integration

package dispatch_test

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
	"github.com/redis/go-redis/v9"

	"tomato-live/internal/auth"
	"tomato-live/internal/config"
	"tomato-live/internal/database"
	"tomato-live/internal/dispatch"
	"tomato-live/internal/orders"
	"tomato-live/internal/riders"
	"tomato-live/internal/server"
)

type testEnv struct {
	db  *database.Client
	app *server.App
	ts  *httptest.Server
}

func newTestEnv(t *testing.T) *testEnv {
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
	app, err := server.NewApp(cfg, db)
	if err != nil {
		_ = db.Close()
		t.Fatalf("server.NewApp: %v", err)
	}
	ts := httptest.NewServer(app.HTTPServer.Handler)

	env := &testEnv{db: db, app: app, ts: ts}
	t.Cleanup(func() {
		ts.Close()
		_ = db.Close()
	})
	return env
}

func (e *testEnv) provisionAndCleanup(t *testing.T, riderCount, restCount, custCount, riderCap int, nearLat, nearLng float64) auth.EvalActorsResponse {
	t.Helper()
	ctx := context.Background()

	code, raw := doJSON(t, http.MethodPost, e.ts.URL+"/api/eval/actors", "", nil, map[string]any{
		"riders":         riderCount,
		"restaurants":    restCount,
		"customers":      custCount,
		"near":           map[string]float64{"lat": nearLat, "lng": nearLng},
		"rider_capacity": riderCap,
	})
	if code != http.StatusCreated {
		t.Fatalf("eval actors status = %d, body = %s", code, raw)
	}
	var actors auth.EvalActorsResponse
	if err := json.Unmarshal(raw, &actors); err != nil {
		t.Fatalf("decode actors: %v", err)
	}

	t.Cleanup(func() {
		pool := e.db.Pool()
		rdb := e.db.Redis()

		var riderIDs, restIDs, custIDs, userIDs []string
		for _, r := range actors.Riders {
			riderIDs = append(riderIDs, r.ID)
			var uid string
			if pool.QueryRow(ctx, `SELECT user_id FROM riders WHERE id = $1`, r.ID).Scan(&uid) == nil {
				userIDs = append(userIDs, uid)
			}
			_ = rdb.ZRem(ctx, riders.GeoKey, r.ID).Err()
			_ = rdb.Del(ctx, riders.AliveKey(r.ID), riders.PosKey(r.ID), riders.ActiveOrdersKey(r.ID), riders.OwnerKey(r.ID)).Err()
		}
		for _, rest := range actors.Restaurants {
			restIDs = append(restIDs, rest.ID)
			var uid string
			if pool.QueryRow(ctx, `SELECT owner_id FROM restaurants WHERE id = $1`, rest.ID).Scan(&uid) == nil {
				userIDs = append(userIDs, uid)
			}
		}
		for _, c := range actors.Customers {
			custIDs = append(custIDs, c.ID)
			userIDs = append(userIDs, c.ID)
		}

		if len(custIDs) > 0 {
			rows, err := pool.Query(ctx, `SELECT id FROM orders WHERE customer_id = ANY($1::uuid[])`, custIDs)
			if err == nil {
				var orderIDs []string
				for rows.Next() {
					var oid string
					if rows.Scan(&oid) == nil {
						orderIDs = append(orderIDs, oid)
					}
				}
				rows.Close()
				for _, oid := range orderIDs {
					_ = rdb.LRem(ctx, dispatch.QueueKey, 0, oid).Err()
					_ = rdb.ZRem(ctx, dispatch.RetryKey, oid).Err()
				}
				if len(orderIDs) > 0 {
					_, _ = pool.Exec(ctx, `DELETE FROM dispatch_offers WHERE order_id = ANY($1::uuid[])`, orderIDs)
					_, _ = pool.Exec(ctx, `DELETE FROM payments WHERE order_id = ANY($1::uuid[])`, orderIDs)
					_, _ = pool.Exec(ctx, `DELETE FROM order_status_history WHERE order_id = ANY($1::uuid[])`, orderIDs)
					_, _ = pool.Exec(ctx, `DELETE FROM order_items WHERE order_id = ANY($1::uuid[])`, orderIDs)
					_, _ = pool.Exec(ctx, `DELETE FROM orders WHERE id = ANY($1::uuid[])`, orderIDs)
				}
			}
			_, _ = pool.Exec(ctx, `DELETE FROM idempotency_keys WHERE user_id = ANY($1::uuid[])`, custIDs)
		}
		if len(restIDs) > 0 {
			_, _ = pool.Exec(ctx, `DELETE FROM menu_items WHERE restaurant_id = ANY($1::uuid[])`, restIDs)
			_, _ = pool.Exec(ctx, `DELETE FROM restaurants WHERE id = ANY($1::uuid[])`, restIDs)
		}
		if len(riderIDs) > 0 {
			_, _ = pool.Exec(ctx, `DELETE FROM riders WHERE id = ANY($1::uuid[])`, riderIDs)
		}
		if len(userIDs) > 0 {
			_, _ = pool.Exec(ctx, `DELETE FROM users WHERE id = ANY($1::uuid[])`, userIDs)
		}
	})

	return actors
}

func (e *testEnv) createReadyOrder(t *testing.T, rest auth.EvalRestaurantActor, cust auth.EvalCustomerActor, dropLat, dropLng float64) string {
	t.Helper()
	ctx := context.Background()

	code, raw := doJSON(t, http.MethodGet, e.ts.URL+"/api/restaurants/"+rest.ID+"/menu", "", nil, nil)
	if code != http.StatusOK {
		t.Fatalf("GET menu = %d, body = %s", code, raw)
	}
	var menu struct {
		Items []orders.MenuItem `json:"items"`
	}
	if err := json.Unmarshal(raw, &menu); err != nil || len(menu.Items) == 0 {
		t.Fatalf("decode menu failed: err=%v len=%d", err, len(menu.Items))
	}

	key := fmt.Sprintf("disp-idem-%d", time.Now().UnixNano())
	code, raw = doJSON(t, http.MethodPost, e.ts.URL+"/api/orders", cust.Token, map[string]string{
		"Idempotency-Key": key,
	}, map[string]any{
		"restaurant_id":    rest.ID,
		"delivery_lat":     dropLat,
		"delivery_lng":     dropLng,
		"delivery_address": "100 Brigade Road, Bengaluru",
		"items":            []map[string]any{{"menu_item_id": menu.Items[0].ID, "quantity": 1}},
	})
	if code != http.StatusCreated {
		t.Fatalf("POST /api/orders = %d, body = %s", code, raw)
	}
	var ord orders.Order
	if err := json.Unmarshal(raw, &ord); err != nil {
		t.Fatalf("decode order: %v", err)
	}

	// Simulate M6 payment settlement so restaurant can ACCEPT -> READY.
	if _, err := e.db.Pool().Exec(ctx, `UPDATE orders SET status = 'PLACED', placed_at = NOW() WHERE id = $1`, ord.ID); err != nil {
		t.Fatalf("set PLACED: %v", err)
	}
	if _, err := e.db.Pool().Exec(ctx, `UPDATE payments SET status = 'SUCCEEDED', updated_at = NOW() WHERE order_id = $1`, ord.ID); err != nil {
		t.Fatalf("set payment SUCCEEDED: %v", err)
	}
	code, raw = doJSON(t, http.MethodPost, e.ts.URL+"/api/orders/"+ord.ID+"/status", rest.Token, nil, map[string]string{
		"status": orders.StatusAccepted,
	})
	if code != http.StatusOK {
		t.Fatalf("ACCEPTED = %d, body = %s", code, raw)
	}
	code, raw = doJSON(t, http.MethodPost, e.ts.URL+"/api/orders/"+ord.ID+"/status", rest.Token, nil, map[string]string{
		"status": orders.StatusReady,
	})
	if code != http.StatusOK {
		t.Fatalf("READY = %d, body = %s", code, raw)
	}
	return ord.ID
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

func clearDispatchKeysForOrder(t *testing.T, rdb *redis.Client, orderID string) {
	t.Helper()
	ctx := context.Background()
	_ = rdb.LRem(ctx, dispatch.QueueKey, 0, orderID).Err()
	_ = rdb.ZRem(ctx, dispatch.RetryKey, orderID).Err()
}

func TestConcurrentAccept20GoroutinesIntegration(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	// Use an isolated coordinate zone (>50km from other tests) so parallel package runs never collide.
	actors := env.provisionAndCleanup(t, 1, 1, 1, 1, 13.5000, 77.5000)
	rider, rest, cust := actors.Riders[0], actors.Restaurants[0], actors.Customers[0]

	orderID := env.createReadyOrder(t, rest, cust, 13.5030, 77.5030)
	clearDispatchKeysForOrder(t, env.db.Redis(), orderID)

	if err := env.app.DispatchWorker.DispatchOnce(ctx, orderID); err != nil {
		t.Fatalf("DispatchOnce: %v", err)
	}

	// Verify GET /api/riders/{id}/offers contract.
	code, raw := doJSON(t, http.MethodGet, env.ts.URL+"/api/riders/"+rider.ID+"/offers", rider.Token, nil, nil)
	if code != http.StatusOK {
		t.Fatalf("GET offers = %d, body = %s", code, raw)
	}
	var offersResp struct {
		Offers []struct {
			OfferID string `json:"offer_id"`
			OrderID string `json:"order_id"`
		} `json:"offers"`
	}
	if err := json.Unmarshal(raw, &offersResp); err != nil || len(offersResp.Offers) != 1 {
		t.Fatalf("unexpected offers response: err=%v body=%s", err, raw)
	}
	offerID := offersResp.Offers[0].OfferID
	if offersResp.Offers[0].OrderID != orderID {
		t.Fatalf("offer order_id = %q, want %q", offersResp.Offers[0].OrderID, orderID)
	}

	// Spawn 20 goroutines simultaneously accepting the same offer.
	const racers = 20
	codes := make([]int, racers)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < racers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			st, _ := doJSON(t, http.MethodPost,
				fmt.Sprintf("%s/api/riders/%s/offers/%s/accept", env.ts.URL, rider.ID, offerID),
				rider.Token, nil, nil)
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
			t.Fatalf("unexpected accept status code: %d", st)
		}
	}
	if okCount != 1 || conflictCount != racers-1 {
		t.Fatalf("got %d x 200 and %d x 409, want 1 x 200 and %d x 409", okCount, conflictCount, racers-1)
	}

	// Verify DB counts & capacity -> BUSY flip (capacity=1).
	var orderStatus, assignedRider, riderStatus string
	var activeOrders, assignedHistoryCount int
	if err := env.db.Pool().QueryRow(ctx, `SELECT status, rider_id FROM orders WHERE id = $1`, orderID).Scan(&orderStatus, &assignedRider); err != nil {
		t.Fatalf("query order: %v", err)
	}
	if err := env.db.Pool().QueryRow(ctx, `SELECT status, active_orders FROM riders WHERE id = $1`, rider.ID).Scan(&riderStatus, &activeOrders); err != nil {
		t.Fatalf("query rider: %v", err)
	}
	if err := env.db.Pool().QueryRow(ctx, `SELECT COUNT(*) FROM order_status_history WHERE order_id = $1 AND to_status = 'ASSIGNED'`, orderID).Scan(&assignedHistoryCount); err != nil {
		t.Fatalf("count history: %v", err)
	}
	if orderStatus != orders.StatusAssigned || assignedRider != rider.ID {
		t.Fatalf("order state = (%s, %s), want (ASSIGNED, %s)", orderStatus, assignedRider, rider.ID)
	}
	if activeOrders != 1 || riderStatus != riders.StatusBusy {
		t.Fatalf("rider state = (%s, active=%d), want (BUSY, active=1)", riderStatus, activeOrders)
	}
	if assignedHistoryCount != 1 {
		t.Fatalf("ASSIGNED history count = %d, want 1", assignedHistoryCount)
	}

	isMember, err := env.db.Redis().SIsMember(ctx, riders.ActiveOrdersKey(rider.ID), orderID).Result()
	if err != nil || !isMember {
		t.Fatalf("expected order in redis active_orders set: err=%v member=%v", err, isMember)
	}

	// Complete delivery: PICKED_UP -> DELIVERED must decrement active_orders back to 0 and return rider to AVAILABLE.
	code, raw = doJSON(t, http.MethodPost, env.ts.URL+"/api/orders/"+orderID+"/status", rider.Token, nil, map[string]string{"status": orders.StatusPickedUp})
	if code != http.StatusOK {
		t.Fatalf("PICKED_UP = %d, body = %s", code, raw)
	}
	code, raw = doJSON(t, http.MethodPost, env.ts.URL+"/api/orders/"+orderID+"/status", rider.Token, nil, map[string]string{"status": orders.StatusDelivered})
	if code != http.StatusOK {
		t.Fatalf("DELIVERED = %d, body = %s", code, raw)
	}

	if err := env.db.Pool().QueryRow(ctx, `SELECT status, active_orders FROM riders WHERE id = $1`, rider.ID).Scan(&riderStatus, &activeOrders); err != nil {
		t.Fatalf("query rider after delivery: %v", err)
	}
	if activeOrders != 0 || riderStatus != riders.StatusAvailable {
		t.Fatalf("rider after delivery = (%s, active=%d), want (AVAILABLE, active=0)", riderStatus, activeOrders)
	}
	isMember, _ = env.db.Redis().SIsMember(ctx, riders.ActiveOrdersKey(rider.ID), orderID).Result()
	if isMember {
		t.Fatalf("expected order removed from redis active_orders after delivery")
	}
}

func TestLateAcceptAndReaperRequeuesIntegration(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	actors := env.provisionAndCleanup(t, 2, 1, 1, 2, 14.0000, 77.5000)
	rider1, rider2, rest, cust := actors.Riders[0], actors.Riders[1], actors.Restaurants[0], actors.Customers[0]

	orderID := env.createReadyOrder(t, rest, cust, 14.0030, 77.5030)
	clearDispatchKeysForOrder(t, env.db.Redis(), orderID)

	if err := env.app.DispatchWorker.DispatchOnce(ctx, orderID); err != nil {
		t.Fatalf("DispatchOnce: %v", err)
	}

	// Look up who received attempt 1.
	var offerID, firstRiderID string
	if err := env.db.Pool().QueryRow(ctx, `
		SELECT id, rider_id FROM dispatch_offers WHERE order_id = $1 AND status = 'PENDING'`, orderID).Scan(&offerID, &firstRiderID); err != nil {
		t.Fatalf("find pending offer: %v", err)
	}
	firstToken := rider1.Token
	expectedNextRider := rider2.ID
	if firstRiderID == rider2.ID {
		firstToken = rider2.Token
		expectedNextRider = rider1.ID
	}

	// Force offer expiry into the past while honoring chk_dispatch_offers_expiry (expires_at > offered_at).
	if _, err := env.db.Pool().Exec(ctx, `
		UPDATE dispatch_offers
		SET offered_at = NOW() - INTERVAL '40 seconds',
		    expires_at = NOW() - INTERVAL '5 seconds'
		WHERE id = $1`, offerID); err != nil {
		t.Fatalf("expire offer timestamp: %v", err)
	}

	// Late accept must return 409 OFFER_EXPIRED_OR_CLAIMED.
	code, raw := doJSON(t, http.MethodPost,
		fmt.Sprintf("%s/api/riders/%s/offers/%s/accept", env.ts.URL, firstRiderID, offerID),
		firstToken, nil, nil)
	if code != http.StatusConflict {
		t.Fatalf("late accept status = %d, want 409 (body=%s)", code, raw)
	}

	// Reaper marks offer EXPIRED and re-queues order_id onto dispatch:queue.
	reaped, err := env.app.DispatchWorker.ReapExpiredOnce(ctx)
	if err != nil || reaped < 1 {
		t.Fatalf("ReapExpiredOnce reaped=%d err=%v", reaped, err)
	}

	var expiredStatus string
	if err := env.db.Pool().QueryRow(ctx, `SELECT status FROM dispatch_offers WHERE id = $1`, offerID).Scan(&expiredStatus); err != nil {
		t.Fatalf("query offer status: %v", err)
	}
	if expiredStatus != "EXPIRED" {
		t.Fatalf("offer status = %q, want EXPIRED", expiredStatus)
	}

	poppedID, ok, err := env.app.DispatchQueue.Pop(ctx, 1*time.Second)
	if err != nil || !ok || poppedID != orderID {
		t.Fatalf("expected re-queued order %s on dispatch:queue, got ok=%v id=%q err=%v", orderID, ok, poppedID, err)
	}

	// Re-dispatch must skip firstRiderID and create attempt 2 for the second rider.
	if err := env.app.DispatchWorker.DispatchOnce(ctx, orderID); err != nil {
		t.Fatalf("re-dispatch DispatchOnce: %v", err)
	}
	var secondRiderID string
	var attemptNum int
	if err := env.db.Pool().QueryRow(ctx, `
		SELECT rider_id, attempt_number FROM dispatch_offers
		WHERE order_id = $1 AND status = 'PENDING'`, orderID).Scan(&secondRiderID, &attemptNum); err != nil {
		t.Fatalf("find attempt 2 offer: %v", err)
	}
	if secondRiderID != expectedNextRider || attemptNum != 2 {
		t.Fatalf("attempt 2 = (rider=%s, attempt=%d), want (rider=%s, attempt=2)", secondRiderID, attemptNum, expectedNextRider)
	}
}

func TestExpiredHeartbeatExcludedFromDispatchIntegration(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	actors := env.provisionAndCleanup(t, 2, 1, 1, 2, 14.5000, 77.5000)
	riderClose, riderFar, rest, cust := actors.Riders[0], actors.Riders[1], actors.Restaurants[0], actors.Customers[0]

	// Place riderClose nearer than riderFar, then delete riderClose's alive heartbeat key.
	code, raw := doJSON(t, http.MethodPost, env.ts.URL+"/api/riders/"+riderClose.ID+"/location", riderClose.Token, nil, map[string]float64{
		"lat": 14.5001, "lng": 77.5001,
	})
	if code != http.StatusOK {
		t.Fatalf("close rider ping = %d body=%s", code, raw)
	}
	code, raw = doJSON(t, http.MethodPost, env.ts.URL+"/api/riders/"+riderFar.ID+"/location", riderFar.Token, nil, map[string]float64{
		"lat": 14.5030, "lng": 77.5030,
	})
	if code != http.StatusOK {
		t.Fatalf("far rider ping = %d body=%s", code, raw)
	}
	if err := env.db.Redis().Del(ctx, riders.AliveKey(riderClose.ID)).Err(); err != nil {
		t.Fatalf("delete alive key: %v", err)
	}

	// Verify NearbyAvailable excludes riderClose.
	nearby, err := env.app.LocationStore.NearbyAvailable(ctx, 14.5000, 77.5000, 5, nil)
	if err != nil {
		t.Fatalf("NearbyAvailable: %v", err)
	}
	for _, nr := range nearby {
		if nr.RiderID == riderClose.ID {
			t.Fatalf("expired-heartbeat rider %s must not appear in NearbyAvailable", riderClose.ID)
		}
	}

	orderID := env.createReadyOrder(t, rest, cust, 14.5050, 77.5050)
	clearDispatchKeysForOrder(t, env.db.Redis(), orderID)

	if err := env.app.DispatchWorker.DispatchOnce(ctx, orderID); err != nil {
		t.Fatalf("DispatchOnce: %v", err)
	}
	var chosenRider string
	if err := env.db.Pool().QueryRow(ctx, `SELECT rider_id FROM dispatch_offers WHERE order_id = $1 AND status = 'PENDING'`, orderID).Scan(&chosenRider); err != nil {
		t.Fatalf("query offer: %v", err)
	}
	if chosenRider != riderFar.ID {
		t.Fatalf("chosen rider = %s, want far alive rider %s", chosenRider, riderFar.ID)
	}
}

func TestOfflineRejectAndRetryBackoffIntegration(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	actors := env.provisionAndCleanup(t, 1, 1, 1, 2, 15.0000, 77.5000)
	rider, rest, cust := actors.Riders[0], actors.Restaurants[0], actors.Customers[0]

	orderID := env.createReadyOrder(t, rest, cust, 15.0030, 77.5030)
	clearDispatchKeysForOrder(t, env.db.Redis(), orderID)

	// Dispatch creates offer, then rider rejects -> order re-queued.
	if err := env.app.DispatchWorker.DispatchOnce(ctx, orderID); err != nil {
		t.Fatalf("DispatchOnce: %v", err)
	}
	var offerID string
	if err := env.db.Pool().QueryRow(ctx, `SELECT id FROM dispatch_offers WHERE order_id = $1 AND status = 'PENDING'`, orderID).Scan(&offerID); err != nil {
		t.Fatalf("query offer: %v", err)
	}
	code, raw := doJSON(t, http.MethodPost,
		fmt.Sprintf("%s/api/riders/%s/offers/%s/reject", env.ts.URL, rider.ID, offerID),
		rider.Token, nil, nil)
	if code != http.StatusOK {
		t.Fatalf("reject = %d body=%s", code, raw)
	}
	poppedID, ok, err := env.app.DispatchQueue.Pop(ctx, 1*time.Second)
	if err != nil || !ok || poppedID != orderID {
		t.Fatalf("expected order %s re-queued after reject, got ok=%v id=%q err=%v", orderID, ok, poppedID, err)
	}

	// Rider goes OFFLINE -> removed from Redis geo & alive key deleted.
	code, raw = doJSON(t, http.MethodPatch, env.ts.URL+"/api/riders/"+rider.ID+"/status", rider.Token, nil, map[string]string{"status": riders.StatusOffline})
	if code != http.StatusOK {
		t.Fatalf("status OFFLINE = %d body=%s", code, raw)
	}
	if _, err := env.db.Redis().ZScore(ctx, riders.GeoKey, rider.ID).Result(); !errors.Is(err, redis.Nil) {
		t.Fatalf("expected OFFLINE rider removed from %s, got err=%v", riders.GeoKey, err)
	}
	if exists, _ := env.db.Redis().Exists(ctx, riders.AliveKey(rider.ID)).Result(); exists != 0 {
		t.Fatalf("expected alive key deleted when OFFLINE, exists=%d", exists)
	}

	// With no eligible riders, DispatchOnce schedules order in dispatch:retry ZSET.
	if err := env.app.DispatchWorker.DispatchOnce(ctx, orderID); err != nil {
		t.Fatalf("DispatchOnce with no riders: %v", err)
	}
	if _, err := env.db.Redis().ZScore(ctx, dispatch.RetryKey, orderID).Result(); err != nil {
		t.Fatalf("expected order %s in %s, got err=%v", orderID, dispatch.RetryKey, err)
	}
	promoted, err := env.app.DispatchQueue.PromoteDueRetries(ctx, time.Now().Add(10*time.Second), 10)
	if err != nil || promoted < 1 {
		t.Fatalf("PromoteDueRetries promoted=%d err=%v", promoted, err)
	}

	// READY -> CANCELLED expires any pending offer cleanly (simulate one pending offer).
	if _, err := env.db.Pool().Exec(ctx, `
		INSERT INTO dispatch_offers (order_id, rider_id, attempt_number, status, offered_at, expires_at)
		VALUES ($1, $2, 2, 'PENDING', NOW(), NOW() + INTERVAL '30 seconds')`,
		orderID, rider.ID,
	); err != nil {
		t.Fatalf("seed pending offer: %v", err)
	}
	code, raw = doJSON(t, http.MethodPost, env.ts.URL+"/api/orders/"+orderID+"/status", rest.Token, nil, map[string]string{"status": orders.StatusCancelled})
	if code != http.StatusOK {
		t.Fatalf("READY -> CANCELLED = %d body=%s", code, raw)
	}
	var st string
	if err := env.db.Pool().QueryRow(ctx, `SELECT status FROM dispatch_offers WHERE order_id = $1 AND attempt_number = 2`, orderID).Scan(&st); err != nil {
		t.Fatalf("query cancelled offer: %v", err)
	}
	if st != "EXPIRED" {
		t.Fatalf("pending offer after READY -> CANCELLED = %q, want EXPIRED", st)
	}
}
