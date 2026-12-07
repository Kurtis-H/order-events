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
 * Kafka unreachable. Found in the Dec 2026 deep scan (B1): placing an order waited for Kafka
 * inside its database transaction, so more such orders than the pool has connections starved
 * every read. The fix was a bounded wait and a fast 503. With the outbox, placing an order no
 * longer waits on Kafka at all: orders are taken while the broker is down, their events wait
 * in the outbox, and reads keep answering.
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

  @org.springframework.beans.factory.annotation.Autowired
  org.springframework.jdbc.core.JdbcTemplate db;

  @BeforeEach
  void setUp() {
    RestAssured.port = port;
  }

  @Test
  void ordersAreTakenAndKeptForKafkaAndReadsKeepAnsweringWhileKafkaIsDown() throws Exception {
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
      Thread.sleep(1_000); // the relay is now waiting on Kafka

      long started = System.nanoTime();
      int read = given().get("/shows/42/seats-sold").then().extract().statusCode();
      Duration readTook = Duration.ofNanos(System.nanoTime() - started);
      assertThat(read).isEqualTo(200);
      assertThat(readTook).as("a read while orders wait on Kafka").isLessThan(Duration.ofSeconds(10));

      for (Future<Integer> order : orders) {
        assertThat(order.get(15, TimeUnit.SECONDS)).as("an order while Kafka is down").isEqualTo(201);
      }
      Long waiting =
          db.queryForObject("SELECT count(*) FROM outbox WHERE published_at IS NULL", Long.class);
      assertThat(waiting).as("every order's event waits in the outbox for Kafka").isEqualTo(ORDERS);
    } finally {
      pool.shutdownNow();
    }
  }
}
