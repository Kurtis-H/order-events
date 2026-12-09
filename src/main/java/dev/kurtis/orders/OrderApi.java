package dev.kurtis.orders;

import java.net.URI;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/** The orders side: takes orders and publishes what happened, keyed by order id. */
@RestController
@RequestMapping("/orders")
public class OrderApi {

  public record OrderRequest(Long showId, Integer seats) {}

  private final JdbcTemplate db;
  private final KafkaTemplate<String, String> kafka;
  private final OrderEventCodec codec;
  private final OutboxRelay relay;
  private final Bugs bugs;
  private final TraceCarry traces;

  public OrderApi(
      JdbcTemplate db,
      KafkaTemplate<String, String> kafka,
      OrderEventCodec codec,
      OutboxRelay relay,
      Bugs bugs,
      TraceCarry traces) {
    this.db = db;
    this.kafka = kafka;
    this.codec = codec;
    this.relay = relay;
    this.bugs = bugs;
    this.traces = traces;
  }

  @PostMapping
  @Transactional
  public ResponseEntity<Map<String, Object>> place(@RequestBody OrderRequest request) {
    if (request.showId() == null || request.showId() < 1) {
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "showId is required");
    }
    if (request.seats() == null || request.seats() < 1 || request.seats() > 10) {
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "seats must be between 1 and 10");
    }
    Long id =
        db.queryForObject(
            "INSERT INTO orders (show_id, seats) VALUES (?, ?) RETURNING id",
            Long.class,
            request.showId(),
            request.seats());
    publish(OrderEvent.of(OrderEvent.PLACED, id, request.showId(), request.seats()));
    return ResponseEntity.created(URI.create("/orders/" + id))
        .body(Map.of("id", id, "showId", request.showId(), "seats", request.seats()));
  }

  @PostMapping("/{id}/cancel")
  @Transactional
  public Map<String, Object> cancel(@PathVariable long id) {
    var rows =
        db.queryForList(
            "UPDATE orders SET cancelled = TRUE WHERE id = ? AND NOT cancelled RETURNING show_id, seats",
            id);
    if (rows.isEmpty()) {
      throw new ResponseStatusException(HttpStatus.CONFLICT, "order " + id + " is unknown or already cancelled");
    }
    long showId = ((Number) rows.get(0).get("show_id")).longValue();
    int seats = ((Number) rows.get(0).get("seats")).intValue();
    publish(OrderEvent.of(OrderEvent.CANCELLED, id, showId, seats));
    return Map.of("id", id, "cancelled", true);
  }

  /** Pending outbox rows and the age of the oldest: how far behind publishing is. */
  @GetMapping("/outbox")
  public Map<String, Object> outbox() {
    return relay.pending();
  }

  /**
   * Writes the event to the outbox in this request's transaction: the order and its event are
   * saved together or not at all, and nothing here waits for Kafka. OutboxRelay publishes it.
   * Before the outbox, the request sent to Kafka and waited inside the transaction: a down
   * broker failed every order, and a crash between the send and the commit could publish an
   * event for an order that was never saved.
   */
  private void publish(OrderEvent event) {
    String key = String.valueOf(event.orderId());
    String payload = codec.write(event);
    if (bugs.on(Bugs.DUAL_WRITE)) {
      // Planted bug: send after the commit, no outbox, failures ignored. A broker that's down
      // (or a crash) at that moment loses the event for good.
      TransactionSynchronizationManager.registerSynchronization(
          new TransactionSynchronization() {
            @Override
            public void afterCommit() {
              try {
                kafka.send(KafkaSetup.ORDERS, key, payload);
              } catch (RuntimeException ignored) {
                // lost
              }
            }
          });
      return;
    }
    db.update(
        "INSERT INTO outbox (message_key, payload, traceparent) VALUES (?, ?, ?)", key, payload, traces.current());
  }
}
