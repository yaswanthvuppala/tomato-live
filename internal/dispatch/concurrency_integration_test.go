//go:build integration

package dispatch_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"tomato-live/internal/auth"
	"tomato-live/internal/config"
	"tomato-live/internal/dispatch"
	"tomato-live/internal/orders"
	"tomato-live/internal/riders"
)

func TestParallelDispatchWorkersSinglePendingOfferIntegration(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	actors := env.provisionAndCleanup(t, 3, 1, 1, 2, 16.0000, 77.5000)
	rest, cust := actors.Restaurants[0], actors.Customers[0]

	orderID := env.createReadyOrder(t, rest, cust, 16.0050, 77.5050)
	clearDispatchKeysForOrder(t, env.db.Redis(), orderID)

	const workers = 10
	errs := make([]error, workers)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			errs[idx] = env.app.DispatchWorker.DispatchOnce(ctx, orderID)
		}(i)
	}
	close(start)
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("worker %d DispatchOnce failed: %v", i, err)
		}
	}

	var pendingCount, distinctRiders int
	if err := env.db.Pool().QueryRow(ctx, `
		SELECT COUNT(*), COUNT(DISTINCT rider_id)
		FROM dispatch_offers
		WHERE order_id = $1 AND status = 'PENDING'`, orderID).Scan(&pendingCount, &distinctRiders); err != nil {
		t.Fatalf("count pending offers: %v", err)
	}
	if pendingCount != 1 || distinctRiders != 1 {
		t.Fatalf("pendingCount=%d distinctRiders=%d, want 1 and 1", pendingCount, distinctRiders)
	}
}

func TestRiderCapacityOverflowAcrossDistinctOrdersIntegration(t *testing.T) {
	cases := []struct {
		name     string
		lat      float64
		capacity int
		orders   int
	}{
		{name: "capacity_2_with_4_orders", lat: 16.1000, capacity: 2, orders: 4},
		{name: "capacity_1_with_3_orders", lat: 16.2000, capacity: 1, orders: 3},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newTestEnv(t)
			ctx := context.Background()
			actors := env.provisionAndCleanup(t, 1, 1, 1, tc.capacity, tc.lat, 77.5000)
			rider, rest, cust := actors.Riders[0], actors.Restaurants[0], actors.Customers[0]

			offerIDs := make([]string, tc.orders)
			orderIDs := make([]string, tc.orders)
			for i := 0; i < tc.orders; i++ {
				oid := env.createReadyOrder(t, rest, cust, tc.lat+0.005, 77.505)
				clearDispatchKeysForOrder(t, env.db.Redis(), oid)
				var offerID string
				if err := env.db.Pool().QueryRow(ctx, `
					INSERT INTO dispatch_offers (order_id, rider_id, attempt_number, status, offered_at, expires_at)
					VALUES ($1, $2, 1, 'PENDING', NOW(), NOW() + INTERVAL '30 seconds')
					RETURNING id`, oid, rider.ID).Scan(&offerID); err != nil {
					t.Fatalf("seed offer %d: %v", i, err)
				}
				orderIDs[i] = oid
				offerIDs[i] = offerID
			}

			codes := make([]int, tc.orders)
			bodies := make([]string, tc.orders)
			var wg sync.WaitGroup
			start := make(chan struct{})
			for i := 0; i < tc.orders; i++ {
				wg.Add(1)
				go func(idx int) {
					defer wg.Done()
					<-start
					st, raw := doJSON(t, http.MethodPost,
						fmt.Sprintf("%s/api/riders/%s/offers/%s/accept", env.ts.URL, rider.ID, offerIDs[idx]),
						rider.Token, nil, nil)
					codes[idx] = st
					bodies[idx] = string(raw)
				}(i)
			}
			close(start)
			wg.Wait()

			var okCount, conflictCount int
			for i, st := range codes {
				switch st {
				case http.StatusOK:
					okCount++
				case http.StatusConflict:
					conflictCount++
				default:
					t.Fatalf("accept[%d] status=%d body=%s", i, st, bodies[i])
				}
			}
			wantConflicts := tc.orders - tc.capacity
			if okCount != tc.capacity || conflictCount != wantConflicts {
				t.Fatalf("got %d x 200 and %d x 409, want %d x 200 and %d x 409",
					okCount, conflictCount, tc.capacity, wantConflicts)
			}

			var activeOrders, assignedCount int
			var riderStatus string
			if err := env.db.Pool().QueryRow(ctx, `SELECT active_orders, status FROM riders WHERE id = $1`, rider.ID).Scan(&activeOrders, &riderStatus); err != nil {
				t.Fatalf("query rider: %v", err)
			}
			if err := env.db.Pool().QueryRow(ctx, `
				SELECT COUNT(*) FROM orders WHERE id = ANY($1::uuid[]) AND rider_id = $2 AND status = 'ASSIGNED'`,
				orderIDs, rider.ID).Scan(&assignedCount); err != nil {
				t.Fatalf("count assigned orders: %v", err)
			}
			if activeOrders != tc.capacity || assignedCount != tc.capacity || riderStatus != riders.StatusBusy {
				t.Fatalf("rider=(active=%d status=%s) assigned=%d, want active=%d status=BUSY assigned=%d",
					activeOrders, riderStatus, assignedCount, tc.capacity, tc.capacity)
			}
		})
	}
}

func TestCancelVsAcceptRaceZeroDeadlockIntegration(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	actors := env.provisionAndCleanup(t, 1, 1, 1, 1, 16.3000, 77.5000)
	rider, rest, cust := actors.Riders[0], actors.Restaurants[0], actors.Customers[0]

	var acceptWins, cancelWins int
	const rounds = 20
	for round := 1; round <= rounds; round++ {
		orderID := env.createReadyOrder(t, rest, cust, 16.305, 77.505)
		clearDispatchKeysForOrder(t, env.db.Redis(), orderID)

		if err := env.app.DispatchWorker.DispatchOnce(ctx, orderID); err != nil {
			t.Fatalf("round %d DispatchOnce: %v", round, err)
		}
		var offerID string
		if err := env.db.Pool().QueryRow(ctx, `
			SELECT id FROM dispatch_offers WHERE order_id = $1 AND status = 'PENDING'`, orderID).Scan(&offerID); err != nil {
			t.Fatalf("round %d query offer: %v", round, err)
		}

		var cancelCode, acceptCode int
		var cancelBody, acceptBody []byte
		var wg sync.WaitGroup
		start := make(chan struct{})
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			cancelCode, cancelBody = doJSON(t, http.MethodPost,
				env.ts.URL+"/api/orders/"+orderID+"/status",
				rest.Token, nil, map[string]string{"status": orders.StatusCancelled, "reason": "race cancel"})
		}()
		go func() {
			defer wg.Done()
			<-start
			acceptCode, acceptBody = doJSON(t, http.MethodPost,
				fmt.Sprintf("%s/api/riders/%s/offers/%s/accept", env.ts.URL, rider.ID, offerID),
				rider.Token, nil, nil)
		}()
		close(start)
		wg.Wait()

		if cancelCode == http.StatusInternalServerError || acceptCode == http.StatusInternalServerError {
			t.Fatalf("round %d deadlock/500: cancel=%d(%s) accept=%d(%s)",
				round, cancelCode, cancelBody, acceptCode, acceptBody)
		}
		if (cancelCode == http.StatusOK) == (acceptCode == http.StatusOK) {
			t.Fatalf("round %d expected exactly one 200 winner: cancel=%d(%s) accept=%d(%s)",
				round, cancelCode, cancelBody, acceptCode, acceptBody)
		}

		var orderStatus, offerStatus string
		var assignedRider *string
		var activeOrders int
		if err := env.db.Pool().QueryRow(ctx, `SELECT status, rider_id FROM orders WHERE id = $1`, orderID).Scan(&orderStatus, &assignedRider); err != nil {
			t.Fatalf("round %d query order: %v", round, err)
		}
		if err := env.db.Pool().QueryRow(ctx, `SELECT status FROM dispatch_offers WHERE id = $1`, offerID).Scan(&offerStatus); err != nil {
			t.Fatalf("round %d query offer: %v", round, err)
		}
		if err := env.db.Pool().QueryRow(ctx, `SELECT active_orders FROM riders WHERE id = $1`, rider.ID).Scan(&activeOrders); err != nil {
			t.Fatalf("round %d query rider: %v", round, err)
		}

		if acceptCode == http.StatusOK {
			acceptWins++
			if orderStatus != orders.StatusAssigned || assignedRider == nil || *assignedRider != rider.ID || offerStatus != "ACCEPTED" || activeOrders != 1 {
				t.Fatalf("round %d inconsistent accept win: order=(%s,%v) offer=%s active=%d",
					round, orderStatus, assignedRider, offerStatus, activeOrders)
			}
			// Reset rider & close out order cleanly before next round.
			if _, err := env.db.Pool().Exec(ctx, `UPDATE orders SET status = 'DELIVERED', picked_up_at = NOW(), delivered_at = NOW() WHERE id = $1`, orderID); err != nil {
				t.Fatalf("round %d cleanup order: %v", round, err)
			}
			if _, err := env.db.Pool().Exec(ctx, `UPDATE riders SET active_orders = 0, status = 'AVAILABLE' WHERE id = $1`, rider.ID); err != nil {
				t.Fatalf("round %d cleanup rider: %v", round, err)
			}
			_ = env.db.Redis().SRem(ctx, riders.ActiveOrdersKey(rider.ID), orderID).Err()
		} else {
			cancelWins++
			if orderStatus != orders.StatusCancelled || assignedRider != nil || offerStatus != "EXPIRED" || activeOrders != 0 {
				t.Fatalf("round %d inconsistent cancel win: order=(%s,%v) offer=%s active=%d",
					round, orderStatus, assignedRider, offerStatus, activeOrders)
			}
		}
	}
	t.Logf("cancel-vs-accept %d rounds passed: acceptWins=%d cancelWins=%d", rounds, acceptWins, cancelWins)
}

func TestReaperVsAcceptRaceAtExpiryBoundaryIntegration(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	actors := env.provisionAndCleanup(t, 1, 1, 1, 1, 16.4000, 77.5000)
	rider, rest, cust := actors.Riders[0], actors.Restaurants[0], actors.Customers[0]

	var acceptedCount, expiredCount int
	const rounds = 20
	for round := 1; round <= rounds; round++ {
		orderID := env.createReadyOrder(t, rest, cust, 16.405, 77.505)
		clearDispatchKeysForOrder(t, env.db.Redis(), orderID)

		var offerID string
		if err := env.db.Pool().QueryRow(ctx, `
			INSERT INTO dispatch_offers (order_id, rider_id, attempt_number, status, offered_at, expires_at)
			VALUES ($1, $2, 1, 'PENDING', NOW() - INTERVAL '30 seconds', NOW() + INTERVAL '40 milliseconds')
			RETURNING id`, orderID, rider.ID).Scan(&offerID); err != nil {
			t.Fatalf("round %d seed offer: %v", round, err)
		}

		// Land right at the expiry boundary so ReapExpiredOnce and AcceptOffer collide.
		time.Sleep(40 * time.Millisecond)

		var reapErr error
		var acceptCode int
		var acceptBody []byte
		var wg sync.WaitGroup
		start := make(chan struct{})
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			_, reapErr = env.app.DispatchWorker.ReapExpiredOnce(ctx)
		}()
		go func() {
			defer wg.Done()
			<-start
			acceptCode, acceptBody = doJSON(t, http.MethodPost,
				fmt.Sprintf("%s/api/riders/%s/offers/%s/accept", env.ts.URL, rider.ID, offerID),
				rider.Token, nil, nil)
		}()
		close(start)
		wg.Wait()

		if reapErr != nil {
			t.Fatalf("round %d reaper err: %v", round, reapErr)
		}
		if acceptCode == http.StatusInternalServerError {
			t.Fatalf("round %d accept 500: %s", round, acceptBody)
		}

		var offerStatus, orderStatus string
		var assignedRider *string
		var activeOrders int
		if err := env.db.Pool().QueryRow(ctx, `SELECT status FROM dispatch_offers WHERE id = $1`, offerID).Scan(&offerStatus); err != nil {
			t.Fatalf("round %d query offer: %v", round, err)
		}
		if err := env.db.Pool().QueryRow(ctx, `SELECT status, rider_id FROM orders WHERE id = $1`, orderID).Scan(&orderStatus, &assignedRider); err != nil {
			t.Fatalf("round %d query order: %v", round, err)
		}
		if err := env.db.Pool().QueryRow(ctx, `SELECT active_orders FROM riders WHERE id = $1`, rider.ID).Scan(&activeOrders); err != nil {
			t.Fatalf("round %d query rider: %v", round, err)
		}

		switch offerStatus {
		case "ACCEPTED":
			acceptedCount++
			if orderStatus != orders.StatusAssigned || assignedRider == nil || *assignedRider != rider.ID || activeOrders != 1 {
				t.Fatalf("round %d inconsistent ACCEPTED: order=(%s,%v) active=%d", round, orderStatus, assignedRider, activeOrders)
			}
			_, _ = env.db.Pool().Exec(ctx, `UPDATE orders SET status = 'DELIVERED', picked_up_at = NOW(), delivered_at = NOW() WHERE id = $1`, orderID)
			_, _ = env.db.Pool().Exec(ctx, `UPDATE riders SET active_orders = 0, status = 'AVAILABLE' WHERE id = $1`, rider.ID)
			_ = env.db.Redis().SRem(ctx, riders.ActiveOrdersKey(rider.ID), orderID).Err()
		case "EXPIRED":
			expiredCount++
			if orderStatus != orders.StatusReady || assignedRider != nil || activeOrders != 0 {
				t.Fatalf("round %d inconsistent EXPIRED: order=(%s,%v) active=%d", round, orderStatus, assignedRider, activeOrders)
			}
		case "PENDING":
			// Possible only if accept failed/lost or reaper ticked 1ms before expiry — verify no assignment happened.
			if orderStatus != orders.StatusReady || assignedRider != nil || activeOrders != 0 {
				t.Fatalf("round %d inconsistent PENDING: order=(%s,%v) active=%d", round, orderStatus, assignedRider, activeOrders)
			}
		default:
			t.Fatalf("round %d unexpected offer status %q", round, offerStatus)
		}
		clearDispatchKeysForOrder(t, env.db.Redis(), orderID)
	}
	t.Logf("reaper-vs-accept %d rounds passed: accepted=%d expired=%d", rounds, acceptedCount, expiredCount)
}

func TestOneWayRouteBatchingIntegration(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	actors := env.provisionAndCleanup(t, 1, 1, 1, 2, 16.5000, 77.5000)
	rider, rest, cust := actors.Riders[0], actors.Restaurants[0], actors.Customers[0]

	// Ensure rider sits right at the restaurant so solo vs batched math is deterministic.
	if code, raw := doJSON(t, http.MethodPost, env.ts.URL+"/api/riders/"+rider.ID+"/location", rider.Token, nil, map[string]float64{
		"lat": 16.5000, "lng": 77.5000,
	}); code != http.StatusOK {
		t.Fatalf("rider location ping = %d body=%s", code, raw)
	}

	// Create a second restaurant ~55m away using the same restaurant owner token to test cross-restaurant batching.
	code, raw := doJSON(t, http.MethodPost, env.ts.URL+"/api/restaurants", rest.Token, nil, map[string]any{
		"name": "Nearby Batch Kitchen",
		"lat":  16.5004,
		"lng":  77.5002,
	})
	if code != http.StatusCreated {
		t.Fatalf("create nearby restaurant = %d body=%s", code, raw)
	}
	var rest2 orders.Restaurant
	if err := json.Unmarshal(raw, &rest2); err != nil {
		t.Fatalf("decode rest2: %v", err)
	}
	t.Cleanup(func() {
		_, _ = env.db.Pool().Exec(ctx, `DELETE FROM menu_items WHERE restaurant_id = $1`, rest2.ID)
		_, _ = env.db.Pool().Exec(ctx, `DELETE FROM restaurants WHERE id = $1`, rest2.ID)
	})
	code, raw = doJSON(t, http.MethodPost, env.ts.URL+"/api/restaurants/"+rest2.ID+"/menu", rest.Token, nil, map[string]any{
		"name":        "Batch Bowl",
		"price_paise": 25000,
	})
	if code != http.StatusCreated {
		t.Fatalf("create rest2 menu item = %d body=%s", code, raw)
	}
	rest2Actor := auth.EvalRestaurantActor{ID: rest2.ID, Token: rest.Token}

	// Order A: North-East (~2.0 km). Dispatch & accept -> rider active_orders=1, status=AVAILABLE.
	orderA := env.createReadyOrder(t, rest, cust, 16.5150, 77.5100)
	clearDispatchKeysForOrder(t, env.db.Redis(), orderA)
	if err := env.app.DispatchWorker.DispatchOnce(ctx, orderA); err != nil {
		t.Fatalf("DispatchOnce orderA: %v", err)
	}
	var offerA string
	if err := env.db.Pool().QueryRow(ctx, `SELECT id FROM dispatch_offers WHERE order_id = $1 AND status = 'PENDING'`, orderA).Scan(&offerA); err != nil {
		t.Fatalf("query offerA: %v", err)
	}
	if code, raw = doJSON(t, http.MethodPost, fmt.Sprintf("%s/api/riders/%s/offers/%s/accept", env.ts.URL, rider.ID, offerA), rider.Token, nil, nil); code != http.StatusOK {
		t.Fatalf("accept orderA = %d body=%s", code, raw)
	}

	// Order C: South-West (opposite direction) from nearby rest2 -> MUST be rejected from batching & scheduled in dispatch:retry.
	orderC := env.createReadyOrder(t, rest2Actor, cust, 16.4650, 77.4750)
	clearDispatchKeysForOrder(t, env.db.Redis(), orderC)
	if err := env.app.DispatchWorker.DispatchOnce(ctx, orderC); err != nil {
		t.Fatalf("DispatchOnce orderC: %v", err)
	}
	var oppOffers int
	if err := env.db.Pool().QueryRow(ctx, `SELECT COUNT(*) FROM dispatch_offers WHERE order_id = $1`, orderC).Scan(&oppOffers); err != nil {
		t.Fatalf("count opp offers: %v", err)
	}
	if oppOffers != 0 {
		t.Fatalf("opposite-direction orderC must not be batched onto rider (got %d offers)", oppOffers)
	}
	if _, err := env.db.Redis().ZScore(ctx, dispatch.RetryKey, orderC).Result(); err != nil && err != redis.Nil {
		t.Fatalf("check retry key error: %v", err)
	} else if err == redis.Nil {
		t.Fatalf("expected unbatched opposite-direction orderC to be scheduled on %s", dispatch.RetryKey)
	}

	// Order B: North-East (same direction / one-way) from nearby rest2 -> MUST be batched onto rider!
	orderB := env.createReadyOrder(t, rest2Actor, cust, 16.5170, 77.5120)
	clearDispatchKeysForOrder(t, env.db.Redis(), orderB)
	if err := env.app.DispatchWorker.DispatchOnce(ctx, orderB); err != nil {
		t.Fatalf("DispatchOnce orderB: %v", err)
	}
	var offerB string
	var detourKm *float64
	if err := env.db.Pool().QueryRow(ctx, `
		SELECT id, detour_km FROM dispatch_offers
		WHERE order_id = $1 AND rider_id = $2 AND status = 'PENDING'`, orderB, rider.ID).Scan(&offerB, &detourKm); err != nil {
		t.Fatalf("expected one-way orderB to be offered to rider: %v", err)
	}
	if detourKm == nil || *detourKm > 2.0 {
		t.Fatalf("expected detour_km in [0, 2.0], got %v", detourKm)
	}

	code, raw = doJSON(t, http.MethodPost, fmt.Sprintf("%s/api/riders/%s/offers/%s/accept", env.ts.URL, rider.ID, offerB), rider.Token, nil, nil)
	if code != http.StatusOK {
		t.Fatalf("accept orderB = %d body=%s", code, raw)
	}
	var acceptRes dispatch.AcceptResult
	if err := json.Unmarshal(raw, &acceptRes); err != nil {
		t.Fatalf("decode acceptB: %v", err)
	}
	if acceptRes.BatchID == nil || *acceptRes.BatchID == "" || acceptRes.ActiveOrders != 2 || acceptRes.RiderStatus != riders.StatusBusy {
		t.Fatalf("unexpected batched AcceptResult: %+v", acceptRes)
	}

	var batchA, batchB string
	if err := env.db.Pool().QueryRow(ctx, `SELECT batch_id FROM orders WHERE id = $1`, orderA).Scan(&batchA); err != nil {
		t.Fatalf("query orderA batch_id: %v", err)
	}
	if err := env.db.Pool().QueryRow(ctx, `SELECT batch_id FROM orders WHERE id = $1`, orderB).Scan(&batchB); err != nil {
		t.Fatalf("query orderB batch_id: %v", err)
	}
	if batchA == "" || batchA != batchB || batchA != *acceptRes.BatchID {
		t.Fatalf("batch_id mismatch: A=%q B=%q res=%q", batchA, batchB, *acceptRes.BatchID)
	}

	// Regression check: deliver Order A so Order B remains active (with batch_id=A),
	// then accept a 3rd same-direction Order D. batch_id A must NOT chain onto Order D (strictly 2 orders per batch_id).
	if code, raw = doJSON(t, http.MethodPost, env.ts.URL+"/api/orders/"+orderA+"/status", rider.Token, nil, map[string]string{"status": orders.StatusPickedUp}); code != http.StatusOK {
		t.Fatalf("orderA PICKED_UP = %d body=%s", code, raw)
	}
	if code, raw = doJSON(t, http.MethodPost, env.ts.URL+"/api/orders/"+orderA+"/status", rider.Token, nil, map[string]string{"status": orders.StatusDelivered}); code != http.StatusOK {
		t.Fatalf("orderA DELIVERED = %d body=%s", code, raw)
	}
	orderD := env.createReadyOrder(t, rest2Actor, cust, 16.5180, 77.5130)
	clearDispatchKeysForOrder(t, env.db.Redis(), orderD)
	if err := env.app.DispatchWorker.DispatchOnce(ctx, orderD); err != nil {
		t.Fatalf("DispatchOnce orderD: %v", err)
	}
	var offerD string
	if err := env.db.Pool().QueryRow(ctx, `
		SELECT id FROM dispatch_offers WHERE order_id = $1 AND rider_id = $2 AND status = 'PENDING'`, orderD, rider.ID).Scan(&offerD); err != nil {
		t.Fatalf("query offerD: %v", err)
	}
	if code, raw = doJSON(t, http.MethodPost, fmt.Sprintf("%s/api/riders/%s/offers/%s/accept", env.ts.URL, rider.ID, offerD), rider.Token, nil, nil); code != http.StatusOK {
		t.Fatalf("accept orderD = %d body=%s", code, raw)
	}
	var batchCount int
	if err := env.db.Pool().QueryRow(ctx, `SELECT COUNT(*) FROM orders WHERE batch_id = $1`, batchA).Scan(&batchCount); err != nil {
		t.Fatalf("count batchA: %v", err)
	}
	if batchCount != 2 {
		t.Fatalf("batch_id %s contains %d orders, want strictly 2", batchA, batchCount)
	}
	var batchD *string
	if err := env.db.Pool().QueryRow(ctx, `SELECT batch_id FROM orders WHERE id = $1`, orderD).Scan(&batchD); err != nil {
		t.Fatalf("query orderD batch_id: %v", err)
	}
	if batchD != nil {
		t.Fatalf("orderD must not chain onto prior batch_id %s, got %q", batchA, *batchD)
	}

	// Verify GET /api/ops/surge RBAC (non-admin -> 403, admin -> 200).
	if code, _ = doJSON(t, http.MethodGet, env.ts.URL+"/api/ops/surge?lat=16.5000&lng=77.5000", cust.Token, nil, nil); code != http.StatusForbidden {
		t.Fatalf("customer GET /api/ops/surge = %d, want 403", code)
	}
	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	signer, err := auth.NewSigner(cfg.JWTSecret, time.Hour)
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}
	adminTok, err := signer.Sign(cust.ID, auth.RoleAdmin)
	if err != nil {
		t.Fatalf("Sign admin: %v", err)
	}
	code, raw = doJSON(t, http.MethodGet, env.ts.URL+"/api/ops/surge?lat=16.5000&lng=77.5000", adminTok, nil, nil)
	if code != http.StatusOK {
		t.Fatalf("admin GET /api/ops/surge = %d body=%s", code, raw)
	}
	var snap dispatch.SurgeSnapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		t.Fatalf("decode surge snapshot: %v", err)
	}
	if snap.Multiplier < 1.0 || snap.Zone == "" {
		t.Fatalf("unexpected surge snapshot: %+v", snap)
	}
	// Clean up rest2 order references before parent cleanup runs.
	for _, oid := range []string{orderA, orderB, orderC, orderD} {
		clearDispatchKeysForOrder(t, env.db.Redis(), oid)
	}
}
