package dev.kurtis.orders;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Both sides of an event-driven flow in one app, so it runs and tests as one unit: the orders
 * side publishes order events to Kafka, and the fulfillment side consumes them to keep seats
 * sold per show. In production they'd be separate services; the contract between them is
 * contracts/order-event.v1.schema.json.
 */
@SpringBootApplication
public class OrderEventsApplication {

  public static void main(String[] args) {
    SpringApplication.run(OrderEventsApplication.class, args);
  }
}
