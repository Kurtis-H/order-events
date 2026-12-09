// Chaos under load: orders at a steady rate while Toxiproxy slows Kafka, cuts it, then
// cuts Postgres twice: as the Kafka backlog drains, and again at steady state. Run with Toxiproxy in front of both (see the chaos job in ci.yml):
//   SHOW=$(date +%s) k6 run perf/chaos.js
//
// Orders taken while Postgres is down may fail; that's allowed. What isn't: an order that
// was accepted and never sold, or sold twice. The job checks that in the database once the
// run is over, since only Postgres knows which orders committed.
import http from "k6/http";
import { check, sleep } from "k6";
import { Counter } from "k6/metrics";

const BASE = __ENV.BASE || "http://localhost:8080";
const TOXI = __ENV.TOXIPROXY || "http://localhost:8474";
const SHOW = Number(__ENV.SHOW);
const SEATS = 2;

const accepted = new Counter("orders_accepted");

export const options = {
  scenarios: {
    orders: {
      executor: "constant-arrival-rate",
      rate: 20,
      timeUnit: "1s",
      duration: "100s",
      preAllocatedVUs: 50,
      maxVUs: 800,
      exec: "order",
    },
    chaos: { executor: "shared-iterations", vus: 1, iterations: 1, exec: "chaos", maxDuration: "110s" },
  },
};

export function order() {
  const r = http.post(`${BASE}/orders`, JSON.stringify({ showId: SHOW, seats: SEATS }), {
    headers: { "Content-Type": "application/json" },
    tags: { name: "POST /orders" },
    timeout: "60s",
  });
  if (r.status === 201) accepted.add(1);
}

function toxi(method, path, body) {
  const r = http.request(method, `${TOXI}${path}`, body ? JSON.stringify(body) : null, {
    headers: { "Content-Type": "application/json" },
    tags: { name: "toxiproxy" },
  });
  check(r, { [`toxiproxy ${method} ${path}`]: (res) => res.status >= 200 && res.status < 300 });
}

const enable = (proxy, enabled) => toxi("POST", `/proxies/${proxy}`, { enabled });

export function chaos() {
  sleep(10);
  console.log("chaos: Kafka 500 ms slower");
  toxi("POST", "/proxies/kafka/toxics", { name: "slow", type: "latency", attributes: { latency: 500 } });
  sleep(10);
  console.log("chaos: Kafka down for 8 s");
  enable("kafka", false);
  sleep(8);
  enable("kafka", true);
  toxi("DELETE", "/proxies/kafka/toxics/slow");
  console.log("chaos: Kafka back; the relay sends the backlog");
  // While no order can commit, no new event exists, so a Postgres cut on its own never
  // meets the consumer mid-message. Cut it while the backlog is arriving instead.
  sleep(0.5);
  console.log("chaos: Postgres down for 5 s while the consumer works through the backlog");
  enable("postgres", false);
  sleep(5);
  enable("postgres", true);
  console.log("chaos: Postgres back");
  // Five seconds is shorter than the connection pool's 30 s wait, so the consumer just
  // waits it out. A longer outage outlasts the wait and the retries.
  sleep(5);
  console.log("chaos: Kafka down for 5 s, to build another backlog");
  enable("kafka", false);
  sleep(5);
  enable("kafka", true);
  sleep(0.5);
  console.log("chaos: Postgres down for 45 s while the consumer works through it");
  enable("postgres", false);
  sleep(45);
  enable("postgres", true);
  console.log("chaos: Postgres back");
  sleep(10);
  console.log("chaos: Postgres down again for 5 s, at steady state");
  enable("postgres", false);
  sleep(5);
  enable("postgres", true);
  console.log("chaos: Postgres back");
}

export function handleSummary(data) {
  const n = data.metrics.orders_accepted ? data.metrics.orders_accepted.values.count : 0;
  return {
    "/tmp/chaos-accepted.json": JSON.stringify({ accepted: n, seats: n * SEATS }),
    stdout: `orders accepted: ${n}\n`,
  };
}
