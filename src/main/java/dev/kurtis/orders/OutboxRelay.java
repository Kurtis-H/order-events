package dev.kurtis.orders;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Publishes the outbox to Kafka in order, then marks what Kafka acknowledged.
 *
 * <p>One pass locks a batch of unpublished rows (SKIP LOCKED, so a second relay instance takes
 * different rows), sends them all and waits for every acknowledgement, and marks the batch in
 * the same transaction. If anything fails or the process dies part way, the transaction rolls
 * back and the whole batch is sent again on the next pass. Rows that Kafka already took
 * arrive twice, and the consumer drops the repeat by messageId.
 */
@Component
public class OutboxRelay {

  private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);
  static final int BATCH = 100;
  static final Duration SEND_TIMEOUT = Duration.ofSeconds(12);

  private final JdbcTemplate db;
  private final KafkaTemplate<String, String> kafka;
  private final TransactionTemplate tx;
  private final TraceCarry traces;

  /** Test seam: die after the sends and before the mark, once. Never set in production. */
  final AtomicBoolean crashAfterSendOnce = new AtomicBoolean();

  public OutboxRelay(
      JdbcTemplate db, KafkaTemplate<String, String> kafka, TransactionTemplate tx, TraceCarry traces) {
    this.db = db;
    this.kafka = kafka;
    this.tx = tx;
    this.traces = traces;
  }

  /** One pass. Returns how many rows it published; throws if a send failed (nothing marked). */
  public int relayOnce() {
    Integer sent =
        tx.execute(
            status -> {
              List<Map<String, Object>> rows =
                  db.queryForList(
                      "SELECT id, message_key, payload, traceparent FROM outbox WHERE published_at IS NULL"
                          + " ORDER BY id LIMIT ? FOR UPDATE SKIP LOCKED",
                      BATCH);
              sendAll(rows);
              if (crashAfterSendOnce.compareAndSet(true, false)) {
                throw new SimulatedCrash();
              }
              if (!rows.isEmpty()) {
                Long[] ids = rows.stream().map(r -> ((Number) r.get("id")).longValue()).toArray(Long[]::new);
                db.update("UPDATE outbox SET published_at = now() WHERE id = ANY (?)", (Object) ids);
              }
              return rows.size();
            });
    return sent == null ? 0 : sent;
  }

  /** Rows waiting to go out, and how long the oldest has waited. */
  public Map<String, Object> pending() {
    return db.queryForMap(
        "SELECT count(*) AS pending,"
            + " coalesce(extract(epoch FROM now() - min(created_at)), 0)::bigint AS \"oldestSeconds\""
            + " FROM outbox WHERE published_at IS NULL");
  }

  /**
   * Hands the whole batch to the producer, then waits for every acknowledgement. Waiting for
   * each one before sending the next capped the relay at one round trip per event: the k6
   * test's burst of 1,500 orders left 1,481 waiting and the oldest 9 s behind. Order is kept:
   * one producer, idempotent, sends each partition's messages in order even with several in
   * flight.
   */
  private void sendAll(List<Map<String, Object>> rows) {
    List<CompletableFuture<?>> acks = new ArrayList<>(rows.size());
    try {
      for (Map<String, Object> row : rows) {
        // Send inside the order's own trace, so the Kafka send and the consumer join it.
        var span = traces.resume((String) row.get("traceparent"), "outbox publish");
        try (var scope = traces.inScope(span)) {
          acks.add(kafka.send(KafkaSetup.ORDERS, (String) row.get("message_key"), (String) row.get("payload")));
        } finally {
          span.end();
        }
      }
      CompletableFuture.allOf(acks.toArray(CompletableFuture[]::new))
          .get(SEND_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("interrupted while publishing", e);
    } catch (Exception e) {
      throw new IllegalStateException("Kafka didn't take an outbox batch of " + rows.size(), e);
    }
  }

  /** What a pass does when the test seam says the process died. */
  static final class SimulatedCrash extends RuntimeException {
    SimulatedCrash() {
      super("simulated crash after send, before marking published");
    }
  }

  void logFailure(RuntimeException e) {
    log.warn("Outbox relay pass failed; the batch stays unpublished and is retried: {}", e.getMessage());
  }
}
