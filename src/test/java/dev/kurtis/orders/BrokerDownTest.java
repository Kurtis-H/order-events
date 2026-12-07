package dev.kurtis.orders;

import static io.restassured.RestAssured.given;
import static org.assertj.core.api.Assertions.assertThat;

import io.restassured.RestAssured;
import io.restassured.http.ContentType;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.testcontainers.containers.PostgreSQLContainer;

/**
 * Kafka unreachable (found in the Dec 2026 deep scan, B1). Placing an order waits for Kafka
 * inside its database transaction, so a wait with no bound held a connection per order for as
 * long as the producer's defaults allow (a minute). More such orders than the pool has
 * connections, and the read endpoints starved too. An order now fails fast with 503, and the
 * rest of the service keeps answering.
 */
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      // Nothing listens here: every send waits for a broker that never answers.
      "spring.kafka.bootstrap-servers=127.0.0.1:1",
      "spring.kafka.listener.auto-startup=false",
      "spring.kafka.admin.auto-create=false",
    })
@Import(BrokerDownTest.PostgresOnly.class)
class BrokerDownTest {

  @TestConfiguration(proxyBeanMethods = false)
  static class PostgresOnly {
    @Bean
    @ServiceConnection
    PostgreSQLContainer postgres() {
      return new PostgreSQLContainer("postgres:16-alpine");
    }
  }

  /** More orders at once than the database pool has connections (10). */
  private static final int ORDERS = 12;

  @Value("${local.server.port}")
  int port;

  @BeforeEach
  void setUp() {
    RestAssured.port = port;
  }

  @Test
  void ordersFailFastAndReadsKeepAnsweringWhileKafkaIsDown() throws Exception {
    ExecutorService pool = Executors.newFixedThreadPool(ORDERS);
    try {
      List<Future<Integer>> orders = new ArrayList<>();
      for (int i = 0; i < ORDERS; i++) {
        orders.add(
            pool.submit(
                () ->
                    given()
                        .contentType(ContentType.JSON)
                        .body("{\"showId\":42,\"seats\":1}")
                        .when()
                        .post("/orders")
                        .then()
                        .extract()
                        .statusCode()));
      }
      Thread.sleep(1_000); // the orders are now waiting on Kafka

      long started = System.nanoTime();
      int read = given().get("/shows/42/seats-sold").then().extract().statusCode();
      Duration readTook = Duration.ofNanos(System.nanoTime() - started);
      assertThat(read).isEqualTo(200);
      assertThat(readTook).as("a read while orders wait on Kafka").isLessThan(Duration.ofSeconds(10));

      for (Future<Integer> order : orders) {
        assertThat(order.get(15, TimeUnit.SECONDS)).isEqualTo(503);
      }
    } finally {
      pool.shutdownNow();
    }
  }
}
