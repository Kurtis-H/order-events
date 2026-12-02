package dev.kurtis.orders;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Writes and reads order events. Reading is a tolerant reader: unknown fields are ignored (so
 * the producer can add optional fields), but every field the contract requires is checked, and
 * a message that breaks it is poison.
 */
public class OrderEventCodec {

  private static final Set<String> TYPES = Set.of(OrderEvent.PLACED, OrderEvent.CANCELLED);

  private final JsonMapper json;
  private final Bugs bugs;

  public OrderEventCodec(JsonMapper json, Bugs bugs) {
    this.json = json;
    this.bugs = bugs;
  }

  public String write(OrderEvent event) {
    Map<String, Object> fields = new LinkedHashMap<>();
    fields.put("schemaVersion", event.schemaVersion());
    fields.put("messageId", event.messageId().toString());
    fields.put("type", event.type());
    fields.put(bugs.on(Bugs.CONTRACT_DRIFT) ? "id" : "orderId", event.orderId());
    fields.put("showId", event.showId());
    fields.put("seats", event.seats());
    fields.put("occurredAt", event.occurredAt());
    return json.writeValueAsString(fields);
  }

  public OrderEvent read(String payload) {
    JsonNode node;
    try {
      node = json.readTree(payload);
    } catch (JacksonException e) {
      throw new Failures.Poison("not JSON: " + e.getOriginalMessage());
    }
    if (node == null || !node.isObject()) {
      throw new Failures.Poison("not a JSON object");
    }
    long version = integer(node, "schemaVersion", 1, 1);
    UUID messageId = uuid(node);
    String type = text(node, "type");
    if (!TYPES.contains(type)) {
      throw new Failures.Poison("unknown type " + type);
    }
    long orderId = integer(node, "orderId", 1, Long.MAX_VALUE);
    long showId = integer(node, "showId", 1, Long.MAX_VALUE);
    int seats = (int) integer(node, "seats", 1, 10);
    String occurredAt = text(node, "occurredAt");
    return new OrderEvent((int) version, messageId, type, orderId, showId, seats, occurredAt);
  }

  private static JsonNode required(JsonNode node, String field) {
    JsonNode value = node.get(field);
    if (value == null || value.isNull()) {
      throw new Failures.Poison("missing " + field);
    }
    return value;
  }

  private static long integer(JsonNode node, String field, long min, long max) {
    JsonNode value = required(node, field);
    if (!value.isIntegralNumber()) {
      throw new Failures.Poison(field + " must be an integer");
    }
    long n = value.asLong();
    if (n < min || n > max) {
      throw new Failures.Poison(field + " out of range: " + n);
    }
    return n;
  }

  private static String text(JsonNode node, String field) {
    JsonNode value = required(node, field);
    if (!value.isString()) {
      throw new Failures.Poison(field + " must be a string");
    }
    return value.asString();
  }

  private static UUID uuid(JsonNode node) {
    String text = text(node, "messageId");
    try {
      return UUID.fromString(text);
    } catch (IllegalArgumentException e) {
      throw new Failures.Poison("messageId is not a UUID: " + text);
    }
  }
}
