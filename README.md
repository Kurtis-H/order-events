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
| `contract-drift` | The producer renames `orderId` to `id` | `producedMessagesMatchTheContract`, and both tests that order through the API |

From the first CI run: all 20 tests pass (7 flow tests, and 13 contract checks counting each rejected-message case), and each bug fails exactly its own tests:

| Bug | Failed | Still passed |
|---|---|---:|
| `no-dedupe` | `aRedeliveredMessageIsAppliedOnce` | 11 of 12 tests |
| `no-dlt` | the three dead-letter tests | 9 of 12 |
| `no-retry` | `aTransientFailureIsRetriedNotDeadLettered` | 11 of 12 |
| `contract-drift` | `producedMessagesMatchTheContract`, `anOrderPlacedThroughTheApiIsFulfilled`, `aCancellationGivesTheSeatsBack` | 9 of 12 |

## Endpoints

| Endpoint | What it does |
|---|---|
| `POST /orders` | Takes an order (`showId`, `seats` 1 to 10) and publishes `OrderPlaced` |
| `POST /orders/{id}/cancel` | Cancels once and publishes `OrderCancelled`; a second cancel is `409` |
| `GET /shows/{id}/seats-sold` | Seats sold, as the fulfillment side sees it |
| `GET /dead-letters` | The latest dead-lettered messages, with the reason each failed |

The order is saved and its event sent in one database transaction, waiting for Kafka's acknowledgement, so a failed send doesn't leave an order without its event. A crash between the two could still, which is what a transactional outbox solves; that's the next step for a real service.

## Run it

Needs Java 21, Maven and Docker.

```bash
mvn verify                 # contract and flow tests; Testcontainers starts Kafka and Postgres
scripts/prove-bugs.sh      # every planted bug, caught by its own tests
```

Maven calls in CI go through [`scripts/mvn-retry.sh`](scripts/mvn-retry.sh), which retries only failed downloads, never a failed test.
