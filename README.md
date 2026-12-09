# order-events

[![CI](https://github.com/Kurtis-H/order-events/actions/workflows/ci.yml/badge.svg)](https://github.com/Kurtis-H/order-events/actions/workflows/ci.yml)

Event-driven testing on Kafka: the booking platform's orders side publishes order events, and a fulfillment side consumes them to keep seats sold per show. The tests prove the four things event-driven systems most often get wrong:

| Property | What could go wrong | How it's handled | Proven by |
|---|---|---|---|
| **A contract** | The producer renames a field and every consumer breaks in production | A [JSON Schema](src/main/resources/contracts/order-event.v1.schema.json), checked from both ends with no broker | [`ContractTest`](src/test/java/dev/kurtis/orders/ContractTest.java) |
| **Idempotency** | Kafka delivers at least once; a redelivered order is counted twice | Each message id is recorded in the same transaction as its effect, and repeats are skipped | `aRedeliveredMessageIsAppliedOnce` |
| **Retries** | A brief outage throws messages away | Transient failures are retried 3 times, 200 ms apart | `aTransientFailureIsRetriedNotDeadLettered` |
| **A dead-letter topic** | One bad message blocks every message behind it, or vanishes without a trace | Poison messages and anything still failing after the retries go to `orders.DLT`, with the reason, and are kept for inspection | `aPoisonMessageIsDeadLetteredAndDoesNotBlockTheNext`, `aBrokenContractIsDeadLetteredWithTheReason`, `aMessageThatKeepsFailingIsDeadLettered` |

The flow tests ([`OrderFlowTest`](src/test/java/dev/kurtis/orders/OrderFlowTest.java)) run against a real Kafka broker and a real Postgres in Docker (Testcontainers), with Awaitility for the asynchronous checks. Messages in those tests are built by hand from the contract, so the consumer is tested independently of the app's own producer.

Spring Boot 4.2, Spring for Apache Kafka, Java 21, Postgres 16 with Flyway, Jackson 3.

## The contract

Version 1 of an order event ([schema](src/main/resources/contracts/order-event.v1.schema.json)):

```json
{
  "schemaVersion": 1,
  "messageId": "1b4e28ba-2fa1-41d2-883f-0016d3cca427",
  "type": "OrderPlaced",
  "orderId": 1001,
  "showId": 7,
  "seats": 2,
  "occurredAt": "2026-12-02T20:15:00Z"
}
```

`ContractTest` checks that:

- everything the producer writes matches the schema;
- the schema's own examples are valid and the consumer reads them;
- every message the schema rejects (9 cases: seats out of range, a missing id, an unknown type, a string where a number belongs, the wrong version) is also rejected by the consumer, so the two can't quietly disagree;
- unknown fields are ignored (a tolerant reader), so the producer can add optional fields without a new version.

## Planted bugs, each proven caught

Each bug is switched on with `APP_BUGS` ([`Bugs.java`](src/main/java/dev/kurtis/orders/Bugs.java)). CI turns each one on, runs the whole suite, and requires that **exactly** the tests written for it fail and every other test passes ([`scripts/prove-bugs.sh`](scripts/prove-bugs.sh)).

| Bug | The mistake | Caught by |
|---|---|---|
| `no-dedupe` | Processed message ids aren't recorded, so a redelivery is applied twice | `aRedeliveredMessageIsAppliedOnce` |
| `no-dlt` | Failures are logged and dropped instead of dead-lettered | the three dead-letter tests |
| `no-retry` | A transient failure goes straight to the dead-letter topic | `aTransientFailureIsRetriedNotDeadLettered` |
| `contract-drift` | The producer renames `orderId` to `id` | `producedMessagesMatchTheContract`, and every test that orders through the API |
| `dual-write` | No outbox: the event is sent after the order commits, with nothing kept to retry it | the four outbox crash tests and the broker-down test |

From the latest CI run: all 25 tests pass (12 flow, crash and broker-down tests, and 13 contract checks counting each rejected-message case), and each bug fails exactly its own tests. The "still passed" column counts test methods, so a parameterised contract test counts once:

| Bug | Failed | Still passed |
|---|---|---:|
| `no-dedupe` | `aRedeliveredMessageIsAppliedOnce`, and the crash test that resends | 15 of 17 tests |
| `no-dlt` | the three dead-letter tests | 14 of 17 |
| `no-retry` | `aTransientFailureIsRetriedNotDeadLettered` | 16 of 17 |
| `contract-drift` | `producedMessagesMatchTheContract` and the five tests that order through the API | 11 of 17 |
| `dual-write` | the four outbox crash tests and the broker-down test | 12 of 17 |

## The outbox, and the crashes it survives

An order and its event commit together. The event is written to an `outbox` table in the order's own transaction, and [`OutboxRelay`](src/main/java/dev/kurtis/orders/OutboxRelay.java) publishes it to Kafka and marks it sent. Placing an order never waits for Kafka, so orders are taken while the broker is down and their events go out when it comes back.

[`OutboxCrashTest`](src/test/java/dev/kurtis/orders/OutboxCrashTest.java) runs the relay by hand, so it can "crash" at the two moments a plain dual write gets wrong:

| Crash | What must happen | Proven by |
|---|---|---|
| After the order commits, before anything is sent | The event is still waiting and goes out on the first pass after restart | `anOrderCommittedJustBeforeACrashStillHasItsEventSentAfterRestart` |
| After Kafka took the events, before they were marked sent | They're sent again with the same message ids, and the consumer applies each once | `aCrashAfterSendingAndBeforeMarkingResendsAndTheConsumerAppliesEachEventOnce` |

So an event can arrive twice but is never lost. The consumer's dedupe by message id makes the repeat harmless, and the `no-dedupe` bug run shows that the crash test fails without it. A relay pass locks its batch with `FOR UPDATE SKIP LOCKED`, so a second instance would take different rows.

## Under load

[`perf/orders.js`](perf/orders.js) runs in its own CI job, against the jar with Postgres and Kafka as service containers. 25 virtual users place 1,500 orders as fast as they can, while a watcher samples `GET /orders/outbox` every half second. At the end it requires seats sold to equal seats ordered exactly: every event arrived, and none was counted twice.

**The first run failed its lag budget.** The 1,500 orders arrived in under two seconds, and the relay fell behind: 1,481 events waiting, the oldest for 9 seconds. The cause was that the relay waited for Kafka to acknowledge each event before sending the next, so it could only manage one round trip per event. It now hands the whole batch to the producer, then waits for every acknowledgement. The idempotent producer keeps each partition's order, and the batch is still marked only after every acknowledgement arrives.

| Run | POST /orders p95 | Most events waiting | Oldest wait | Delivered exactly once |
|---|---:|---:|---:|---|
| Waiting for each ack | 57 ms | 1,481 | 9 s (budget 5 s) | 3,000 of 3,000 seats |
| Whole batch, then the acks | 82 ms | 540 | under 1 s | 3,000 of 3,000 seats |

## Chaos under load

The outbox promises no lost and no doubled events when Kafka or Postgres fails. The [chaos job](.github/workflows/ci.yml) tests that promise under load. It puts [Toxiproxy](https://github.com/Shopify/toxiproxy) between the service and both Kafka and Postgres, sends 20 orders a second for 100 s ([`perf/chaos.js`](perf/chaos.js)), and meanwhile:

- adds 500 ms of latency to Kafka, then cuts it for 8 s;
- cuts Postgres for 5 s just as the Kafka backlog starts arriving at the consumer;
- builds another backlog, then cuts Postgres for 45 s, longer than the connection pool's 30 s wait;
- cuts Postgres once more at steady state.

Kafka advertises the proxy's address, so every connection goes through it, not just the first. Afterwards [`scripts/check-chaos.sh`](scripts/check-chaos.sh) reads the database directly and requires:
- every committed order to be sold exactly once;
- nothing to be dead-lettered (an outage isn't a poison message);
- every order k6 was told was accepted to exist.

**Result: no bug.** On the last run, 1,461 orders were accepted, 2,922 seats were committed and 2,922 were sold, with nothing left unsent and nothing dead-lettered. Orders sent while Postgres was down failed with an error, and none was reported accepted without being saved.

The first version of the test passed for the wrong reason. It cut Postgres while nothing was in flight: with Postgres down no order commits, so no new event exists for the consumer to fail on. The cuts now land while a backlog is draining.

The consumer survives the 45 s cut because each retry waits up to 30 s for a connection, so its retries span about two minutes. An outage longer than that would send events to the dead-letter topic, from which they would have to be replayed.

## Mutation testing

[PIT](https://pitest.org/) makes small changes to the service and requires a test to fail for each one. Every test here runs against real Kafka and Postgres, so it runs as its own CI job and fails below 85%. The first run killed 65 of 72 mutants (90%).

The first run also found a gap: `POST /orders/{id}/cancel` could return an empty body and the cancellation test still passed, because it checked only the status. It now checks the body as well.

Most of the remaining survivors are:
- logging, or test seams;
- interrupt handling during shutdown;
- a planted-bug branch;
- the dead-letter listing, which the contract tests read through the database rather than the endpoint.

## Tracing

The service is traced with OpenTelemetry, which exports over OTLP when an endpoint is configured (`MANAGEMENT_OPENTELEMETRY_TRACING_EXPORT_OTLP_ENDPOINT`). Kafka sends and receives join a trace through the `traceparent` header. [`TracingTest`](src/test/java/dev/kurtis/orders/TracingTest.java) collects spans in memory and requires one order to be one trace, from the HTTP request through the Kafka send to the consumer, with the consumer's parent being the send.

That test failed on its first run. The outbox sends later, on the relay's thread, after the request has finished. So the request's trace held only the server span, and every event started a trace of its own: you could not follow an order from the request to the consumer. Each outbox row now keeps the `traceparent` of the request that wrote it, and the relay sends inside a span resumed from it. A failed message's trip to the dead-letter topic shows up in the same trace.

## Endpoints

| Endpoint | What it does |
|---|---|
| `POST /orders` | Takes an order (`showId`, `seats` 1 to 10) and publishes `OrderPlaced` |
| `POST /orders/{id}/cancel` | Cancels once and publishes `OrderCancelled`; a second cancel is `409` |
| `GET /shows/{id}/seats-sold` | Seats sold, as the fulfillment side sees it |
| `GET /dead-letters` | The latest dead-lettered messages, with the reason each failed |
| `GET /orders/outbox` | Events waiting to be published, and the age of the oldest: how far behind publishing is |

The order and its event are saved in one database transaction through the outbox (above).

## Run it

Needs Java 21, Maven and Docker.

```bash
mvn verify                 # contract and flow tests; Testcontainers starts Kafka and Postgres
scripts/prove-bugs.sh      # every planted bug, caught by its own tests
```

Maven calls in CI go through [`scripts/mvn-retry.sh`](scripts/mvn-retry.sh), which retries only failed downloads, never a failed test.
