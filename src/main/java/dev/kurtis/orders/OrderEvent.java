package dev.kurtis.orders;

import java.time.Instant;
import java.util.UUID;

/** One message on the orders topic: version 1 of the contract. */
public record OrderEvent(
    int schemaVersion,
    UUID messageId,
    String type,
    long orderId,
    long showId,
    int seats,
    String occurredAt) {

  public static final String PLACED = "OrderPlaced";
  public static final String CANCELLED = "OrderCancelled";

  public static OrderEvent of(String type, long orderId, long showId, int seats) {
    return new OrderEvent(1, UUID.randomUUID(), type, orderId, showId, seats, Instant.now().toString());
  }
}
