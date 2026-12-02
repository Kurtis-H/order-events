package dev.kurtis.orders;

import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

/**
 * The fulfillment side: keeps seats sold per show from the order events. Kafka delivers at
 * least once, so the same message can arrive again (a rebalance, a crash before the offset
 * commit); recording each message id in the same transaction makes processing idempotent.
 */
@Component
public class Fulfillment {

  private final JdbcTemplate db;
  private final OrderEventCodec codec;
  private final TransientFaults faults;
  private final Bugs bugs;

  public Fulfillment(JdbcTemplate db, OrderEventCodec codec, TransientFaults faults, Bugs bugs) {
    this.db = db;
    this.codec = codec;
    this.faults = faults;
    this.bugs = bugs;
  }

  @KafkaListener(topics = KafkaSetup.ORDERS)
  @Transactional
  public void on(ConsumerRecord<String, String> record) {
    OrderEvent event = codec.read(record.value()); // Failures.Poison if it breaks the contract
    faults.maybeFail(); // Failures.Transient while a dependency is "down"
    if (!bugs.on(Bugs.NO_DEDUPE)) {
      int fresh =
          db.update(
              "INSERT INTO processed_messages (message_id) VALUES (?) ON CONFLICT DO NOTHING",
              event.messageId());
      if (fresh == 0) {
        return; // already applied: a redelivery
      }
    }
    int change = OrderEvent.PLACED.equals(event.type()) ? event.seats() : -event.seats();
    db.update(
        "INSERT INTO seats_sold (show_id, seats) VALUES (?, ?) "
            + "ON CONFLICT (show_id) DO UPDATE SET seats = seats_sold.seats + EXCLUDED.seats",
        event.showId(),
        change);
  }

  /** Seats sold for a show, as the fulfillment side sees it. */
  @RestController
  static class SeatsSold {
    private final JdbcTemplate db;

    SeatsSold(JdbcTemplate db) {
      this.db = db;
    }

    @GetMapping("/shows/{showId}/seats-sold")
    Map<String, Object> get(@PathVariable long showId) {
      Integer seats =
          db.query(
              "SELECT seats FROM seats_sold WHERE show_id = ?",
              rs -> rs.next() ? rs.getInt(1) : 0,
              showId);
      return Map.of("showId", showId, "seatsSold", seats);
    }
  }
}
