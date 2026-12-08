// Load test for order-events: orders at a steady rate while a watcher samples the outbox.
// Run against a started service with Kafka and Postgres: k6 run perf/orders.js.
//
// It checks the three things the outbox promises under load: taking an order stays fast
// (it no longer waits for Kafka), the outbox drains as fast as orders arrive, and every
// event reaches the consumer exactly once (seats sold equals seats ordered at the end).
import http from "k6/http";
import { check, sleep } from "k6";
import { Trend } from "k6/metrics";

const BASE = __ENV.BASE || "http://localhost:8080";
const ORDERS = 1500;
const SEATS = 2;

const pending = new Trend("outbox_pending");
const oldest = new Trend("outbox_oldest_seconds");

export const options = {
  scenarios: {
    orders: { executor: "shared-iterations", vus: 25, iterations: ORDERS, maxDuration: "2m", exec: "order" },
    watch: { executor: "constant-vus", vus: 1, duration: "40s", exec: "watch" },
  },
  thresholds: {
    "http_req_duration{name:POST /orders}": ["p(95)<200"],
    "http_req_failed{scenario:orders}": ["rate<0.001"],
    outbox_oldest_seconds: ["max<5"],
    checks: ["rate==1"],
  },
};

export function setup() {
  return { show: Math.floor(Date.now() / 1000) };
}

export function order({ show }) {
  const r = http.post(`${BASE}/orders`, JSON.stringify({ showId: show, seats: SEATS }), {
    headers: { "Content-Type": "application/json" },
    tags: { name: "POST /orders" },
  });
  check(r, { "order taken": (res) => res.status === 201 });
}

export function watch() {
  const r = http.get(`${BASE}/orders/outbox`, { tags: { name: "GET /orders/outbox" } });
  if (r.status === 200) {
    pending.add(r.json("pending"));
    oldest.add(r.json("oldestSeconds"));
  }
  sleep(0.5);
}

export function teardown({ show }) {
  const want = ORDERS * SEATS;
  let sold = -1;
  for (let i = 0; i < 60 && sold !== want; i++) {
    const r = http.get(`${BASE}/shows/${show}/seats-sold`);
    sold = r.status === 200 ? r.json("seatsSold") : -1;
    if (sold !== want) sleep(0.5);
  }
  const outbox = http.get(`${BASE}/orders/outbox`).json();
  check(null, {
    [`every event delivered once: ${want} seats sold (got ${sold})`]: () => sold === want,
    "the outbox is empty": () => outbox.pending === 0,
  });
}
