package dev.kurtis.orders;

import java.net.URI;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.annotation.Transactional;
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

  /** Longer than the producer's own delivery timeout, so that one normally answers first. */
  static final Duration SEND_TIMEOUT = Duration.ofSeconds(12);

  private final JdbcTemplate db;
  private final KafkaTemplate<String, String> kafka;
  private final OrderEventCodec codec;

  public OrderApi(JdbcTemplate db, KafkaTemplate<String, String> kafka, OrderEventCodec codec) {
    this.db = db;
    this.kafka = kafka;
    this.codec = codec;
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

  /**
   * Sends and waits for Kafka's acknowledgement, inside the database transaction: if the send
   * fails, the order isn't saved either. (A transactional outbox would also survive a crash
   * between the two; that's the next step for a real service.)
   *
   * <p>The wait is bounded, here and in the producer's settings (application.properties): this
   * request holds a database connection until it returns, so an unbounded wait on a down broker
   * let a handful of orders take every connection, and the reads failed too.
   */
  private void publish(OrderEvent event) {
    try {
      kafka
          .send(KafkaSetup.ORDERS, String.valueOf(event.orderId()), codec.write(event))
          .get(SEND_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("interrupted while publishing", e);
    } catch (ExecutionException
        | TimeoutException
        | org.apache.kafka.common.KafkaException
        | org.springframework.kafka.KafkaException e) {
      // The KafkaExceptions: the producer gave up before sending (no broker within
      // max.block.ms), thrown here rather than through the future, depending on the version.
      throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "could not publish the order event");
    }
  }
}
