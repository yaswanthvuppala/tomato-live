import http from 'k6/http';
import crypto from 'k6/crypto';
import { check, sleep } from 'k6';
import { Counter } from 'k6/metrics';

// Tomato Live Day 5 End-to-End Load & Concurrency Test
// Run locally:
//   BASE_URL=http://localhost:8081 WEBHOOK_SECRET=whsec_aiopen_r2_test k6 run tests/load/dispatch.js
// Or via Docker:
//   docker run --rm -i --network host -v "$PWD/tests/load:/load" grafana/k6 run -e BASE_URL=http://127.0.0.1:8081 -e WEBHOOK_SECRET=whsec_aiopen_r2_test /load/dispatch.js

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8081';
const WEBHOOK_SECRET = __ENV.WEBHOOK_SECRET || 'whsec_aiopen_r2_test';

const idempotentReplays = new Counter('idempotent_replays');
const acceptWins = new Counter('accept_wins');
const acceptConflicts = new Counter('accept_conflicts');

export const options = {
  scenarios: {
    // 1. 100 riders streaming GPS pings every 5 seconds for 2 minutes.
    rider_pings: {
      executor: 'constant-vus',
      vus: 100,
      duration: '2m',
      exec: 'pingRiderLocation',
      gracefulStop: '10s',
    },
    // 2. 300 orders over 2 minutes (~2.5 orders/sec) with idempotency retries, signed webhooks, and READY transitions.
    order_flow: {
      executor: 'constant-arrival-rate',
      rate: 300,
      timeUnit: '2m',
      duration: '2m',
      preAllocatedVUs: 20,
      maxVUs: 60,
      exec: 'createPayAndMarkReady',
      gracefulStop: '15s',
    },
    // 3. Riders polling offers and racing concurrent / duplicate / late accepts.
    rider_dispatch: {
      executor: 'constant-vus',
      vus: 40,
      duration: '2m15s',
      exec: 'pollAndRaceAcceptOffers',
      gracefulStop: '10s',
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.05'], // excludes intentional 409 duplicate accept races counted separately
    http_req_duration: ['p(95)<1500'],
  },
};

function authHeaders(token, extra = {}) {
  return Object.assign(
    {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${token}`,
    },
    extra,
  );
}

function signWebhook(bodyStr) {
  const ts = Math.floor(Date.now() / 1000);
  const sig = crypto.hmac('sha256', WEBHOOK_SECRET, `${ts}.${bodyStr}`, 'hex');
  return `t=${ts},v1=${sig}`;
}

export function setup() {
  const actorsRes = http.post(
    `${BASE_URL}/api/eval/actors`,
    JSON.stringify({
      riders: 100,
      restaurants: 10,
      customers: 100,
      near: { lat: 12.9716, lng: 77.5946 },
      rider_capacity: 2,
    }),
    { headers: { 'Content-Type': 'application/json' } },
  );

  check(actorsRes, {
    'eval actors status is 201': (r) => r.status === 201,
  });

  const actors = actorsRes.json();
  const restaurantsWithMenu = actors.restaurants.map((rest) => {
    const menuRes = http.get(`${BASE_URL}/api/restaurants/${rest.id}/menu`);
    check(menuRes, { 'menu fetch 200': (r) => r.status === 200 });
    const items = menuRes.json('items') || [];
    return {
      id: rest.id,
      token: rest.token,
      menuItemId: items[0].id,
      pricePaise: items[0].price_paise,
    };
  });

  return {
    riders: actors.riders,
    restaurants: restaurantsWithMenu,
    customers: actors.customers,
  };
}

export function pingRiderLocation(data) {
  const rider = data.riders[(__VU - 1) % data.riders.length];
  const jitterLat = (Math.random() - 0.5) * 0.02;
  const jitterLng = (Math.random() - 0.5) * 0.02;

  const res = http.post(
    `${BASE_URL}/api/riders/${rider.id}/location`,
    JSON.stringify({
      lat: 12.9716 + jitterLat,
      lng: 77.5946 + jitterLng,
      heading: Math.floor(Math.random() * 360),
      speed_mps: 6.1,
    }),
    { headers: authHeaders(rider.token) },
  );

  check(res, {
    'rider ping 200': (r) => r.status === 200,
  });

  sleep(5);
}

export function createPayAndMarkReady(data) {
  const idx = (__VU + __ITER) % data.customers.length;
  const cust = data.customers[idx];
  const rest = data.restaurants[(__VU + __ITER) % data.restaurants.length];
  const idemKey = `k6-order-${__VU}-${__ITER}-${Date.now()}`;

  const orderBody = JSON.stringify({
    restaurant_id: rest.id,
    delivery_lat: 12.975 + (Math.random() - 0.5) * 0.01,
    delivery_lng: 77.598 + (Math.random() - 0.5) * 0.01,
    delivery_address: `Load Test Address ${__VU}-${__ITER}`,
    items: [{ menu_item_id: rest.menuItemId, quantity: 1 }],
  });

  const orderRes = http.post(`${BASE_URL}/api/orders`, orderBody, {
    headers: authHeaders(cust.token, { 'Idempotency-Key': idemKey }),
  });
  check(orderRes, {
    'create order 201': (r) => r.status === 201,
  });
  if (orderRes.status !== 201) {
    return;
  }

  const order = orderRes.json();

  // Retry ~20% of order creations with identical Idempotency-Key to stress replay protection.
  if (__ITER % 5 === 0) {
    const retryRes = http.post(`${BASE_URL}/api/orders`, orderBody, {
      headers: authHeaders(cust.token, { 'Idempotency-Key': idemKey }),
    });
    const sameOrder = retryRes.status === 201 && retryRes.json('id') === order.id;
    check(retryRes, { 'idempotent replay returns same order': () => sameOrder });
    if (sameOrder) {
      idempotentReplays.add(1);
    }
  }

  // If order starts in PENDING_PAYMENT, confirm payment via signed HMAC webhook.
  if (order.status === 'PENDING_PAYMENT') {
    const webhookBody = JSON.stringify({
      id: `evt_k6_${order.id}`,
      type: 'payment.succeeded',
      data: {
        order_id: order.id,
        amount: order.total_paise,
      },
    });
    const whRes = http.post(`${BASE_URL}/api/payments/webhook`, webhookBody, {
      headers: {
        'Content-Type': 'application/json',
        'X-Signature': signWebhook(webhookBody),
      },
    });
    check(whRes, { 'webhook payment.succeeded 200': (r) => r.status === 200 });
  } else if (order.status === 'PLACED') {
    const acceptRes = http.post(
      `${BASE_URL}/api/orders/${order.id}/status`,
      JSON.stringify({ status: 'ACCEPTED' }),
      { headers: authHeaders(rest.token) },
    );
    check(acceptRes, { 'order ACCEPTED 200': (r) => r.status === 200 });
  }

  // Advance to READY via POST (NOT PATCH), pushing order_id onto Redis dispatch:queue.
  const readyRes = http.post(
    `${BASE_URL}/api/orders/${order.id}/status`,
    JSON.stringify({ status: 'READY', reason: 'k6 kitchen ready' }),
    { headers: authHeaders(rest.token) },
  );
  check(readyRes, { 'order READY 200': (r) => r.status === 200 });
}

export function pollAndRaceAcceptOffers(data) {
  const rider = data.riders[(__VU + __ITER) % data.riders.length];

  const offersRes = http.get(`${BASE_URL}/api/riders/${rider.id}/offers`, {
    headers: authHeaders(rider.token),
  });
  check(offersRes, { 'list offers 200': (r) => r.status === 200 });
  if (offersRes.status !== 200) {
    sleep(1);
    return;
  }

  const offers = offersRes.json('offers') || [];
  if (offers.length === 0) {
    sleep(1);
    return;
  }

  const offer = offers[0];
  const acceptUrl = `${BASE_URL}/api/riders/${rider.id}/offers/${offer.offer_id}/accept`;

  // Fire 2 concurrent/back-to-back accepts for the same offer_id to stress duplicate-accept guards.
  const responses = http.batch([
    ['POST', acceptUrl, null, { headers: authHeaders(rider.token), responseCallback: http.expectedStatuses(200, 409) }],
    ['POST', acceptUrl, null, { headers: authHeaders(rider.token), responseCallback: http.expectedStatuses(200, 409) }],
  ]);

  let wins = 0;
  responses.forEach((res) => {
    if (res.status === 200) {
      wins += 1;
      acceptWins.add(1);
    } else if (res.status === 409) {
      acceptConflicts.add(1);
    }
  });

  check(responses, {
    'at most one accept succeeds per batch': () => wins <= 1,
  });

  // If this rider won the offer, quickly advance PICKED_UP -> DELIVERED so capacity frees up under load.
  if (wins === 1) {
    sleep(0.5);
    const pickup = http.post(
      `${BASE_URL}/api/orders/${offer.order_id}/status`,
      JSON.stringify({ status: 'PICKED_UP' }),
      { headers: authHeaders(rider.token) },
    );
    if (pickup.status === 200) {
      sleep(0.5);
      http.post(
        `${BASE_URL}/api/orders/${offer.order_id}/status`,
        JSON.stringify({ status: 'DELIVERED' }),
        { headers: authHeaders(rider.token) },
      );
    }
  } else {
    sleep(0.5);
  }
}
