package dev.kurtis.orders;

import static io.restassured.RestAssured.given;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.restassured.RestAssured;
import io.restassured.http.ContentType;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;

/**
 * The whole flow against a real Kafka and Postgres: orders published, consumed, retried,
 * deduplicated and dead-lettered. Each test uses its own show id, so tests never see each
 * other's seats.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(Containers.class)
class OrderFlowTest {

  private static final Duration PATIENCE = Duration.ofSeconds(20);

  @Autowired KafkaTemplate<String, String> kafka;
  @Autowired JdbcTemplate db;
  @Autowired TransientFaults faults;

  @Value("${local.server.port}")
  int port;

  long show;

  @BeforeEach
  void setUp() {
    RestAssured.port = port;
    show = ThreadLocalRandom.current().nextLong(1, 1_000_000_000_000L);
    faults.clear();
  }

  @AfterEach
  void tearDown() {
    faults.clear();
  }

  /** A message built by hand from the contract, independent of the app's own producer. */
  static String message(UUID messageId, String type, long orderId, long showId, int seats) {
    return "{\"schemaVersion\":1,\"messageId\":\"" + messageId + "\",\"type\":\"" + type
        + "\",\"orderId\":" + orderId + ",\"showId\":" + showId + ",\"seats\":" + seats
        + ",\"occurredAt\":\"2026-12-02T20:15:00Z\"}";
  }

  void send(String payload) throws Exception {
    kafka.send(KafkaSetup.ORDERS, "test", payload).get();
  }

  int sold(long showId) {
    List<Integer> seats = db.queryForList("SELECT seats FROM seats_sold WHERE show_id = ?", Integer.class, showId);
    return seats.isEmpty() ? 0 : seats.get(0);
  }

  List<String> deadLettersContaining(String marker) {
    return db.queryForList(
        "SELECT coalesce(reason, '') FROM dead_letters WHERE payload LIKE ?", String.class, "%" + marker + "%");
  }

  long placeThroughTheApi(int seats) {
    return given()
        .contentType(ContentType.JSON)
        .body("{\"showId\":" + show + ",\"seats\":" + seats + "}")
        .when()
        .post("/orders")
        .then()
        .statusCode(201)
        .extract()
        .jsonPath()
        .getLong("id");
  }

  @Test
  void anOrderPlacedThroughTheApiIsFulfilled() {
    placeThroughTheApi(3);

    await().atMost(PATIENCE).untilAsserted(() -> assertThat(sold(show)).isEqualTo(3));
    given().get("/shows/{id}/seats-sold", show).then().statusCode(200);
  }

  @Test
  void aCancellationGivesTheSeatsBack() {
    long order = placeThroughTheApi(4);
    await().atMost(PATIENCE).untilAsserted(() -> assertThat(sold(show)).isEqualTo(4));

    var body = given().post("/orders/{id}/cancel", order).then().statusCode(200).extract().jsonPath();
    // Checked because PIT showed an empty body passed this test (a surviving mutant).
    assertThat(body.getLong("id")).isEqualTo(order);
    assertThat(body.getBoolean("cancelled")).isTrue();
    await().atMost(PATIENCE).untilAsserted(() -> assertThat(sold(show)).isZero());

    given().post("/orders/{id}/cancel", order).then().statusCode(409); // only once
  }

  @Test
  void aRedeliveredMessageIsAppliedOnce() throws Exception {
    String placed = message(UUID.randomUUID(), OrderEvent.PLACED, 1, show, 2);
    send(placed);
    send(placed); // what Kafka does after a rebalance or a crash before the offset commit

    // One partition, so once a later message is applied, both copies have been handled.
    long sentinel = show + 1;
    send(message(UUID.randomUUID(), OrderEvent.PLACED, 2, sentinel, 1));
    await().atMost(PATIENCE).untilAsserted(() -> assertThat(sold(sentinel)).isEqualTo(1));

    assertThat(sold(show)).as("seats sold after a duplicate").isEqualTo(2);
  }

  @Test
  void aPoisonMessageIsDeadLetteredAndDoesNotBlockTheNext() throws Exception {
    String marker = UUID.randomUUID().toString();
    send("this is not JSON " + marker);
    send(message(UUID.randomUUID(), OrderEvent.PLACED, 3, show, 1));

    await().atMost(PATIENCE).untilAsserted(() -> assertThat(sold(show)).isEqualTo(1));
    await().atMost(PATIENCE).untilAsserted(
        () -> assertThat(deadLettersContaining(marker)).singleElement().asString().contains("not JSON"));
  }

  @Test
  void aBrokenContractIsDeadLetteredWithTheReason() throws Exception {
    UUID id = UUID.randomUUID();
    send(message(id, OrderEvent.PLACED, 4, show, 2).replace("\"orderId\"", "\"id\""));

    await().atMost(PATIENCE).untilAsserted(
        () -> assertThat(deadLettersContaining(id.toString())).singleElement().asString().contains("missing orderId"));
    assertThat(sold(show)).isZero();
  }

  @Test
  void aTransientFailureIsRetriedNotDeadLettered() throws Exception {
    faults.failNext(2); // fewer than the retries
    UUID id = UUID.randomUUID();
    send(message(id, OrderEvent.PLACED, 5, show, 2));

    await().atMost(PATIENCE).untilAsserted(() -> assertThat(sold(show)).isEqualTo(2));
    assertThat(deadLettersContaining(id.toString())).isEmpty();
  }

  @Test
  void aMessageThatKeepsFailingIsDeadLettered() throws Exception {
    faults.failNext((int) KafkaSetup.RETRIES + 1); // the first try and every retry
    UUID id = UUID.randomUUID();
    send(message(id, OrderEvent.PLACED, 6, show, 2));

    await().atMost(PATIENCE).untilAsserted(
        () -> assertThat(deadLettersContaining(id.toString())).singleElement().asString().contains("briefly unavailable"));
    assertThat(sold(show)).isZero();
  }
}
