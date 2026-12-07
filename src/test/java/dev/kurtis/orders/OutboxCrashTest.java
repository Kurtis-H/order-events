package dev.kurtis.orders;

import static io.restassured.RestAssured.given;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import io.restassured.RestAssured;
import io.restassured.http.ContentType;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Crashes at the two moments a dual write loses or doubles an event, with the relay run by
 * hand (app.outbox.poll=false) so each pass happens exactly when the test says.
 *
 * <ul>
 *   <li>After the order commits and before anything is sent: the event must still go out once
 *       the process is back.
 *   <li>After Kafka took the events and before they were marked sent: they go out again on the
 *       next pass, and the consumer must apply each one once.
 * </ul>
 */
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = "app.outbox.poll=false")
@Import(Containers.class)
class OutboxCrashTest {

  private static final Duration PATIENCE = Duration.ofSeconds(20);

  @Autowired OutboxRelay relay;
  @Autowired JdbcTemplate db;

  @Value("${local.server.port}")
  int port;

  long show;

  @BeforeEach
  void setUp() {
    RestAssured.port = port;
    show = ThreadLocalRandom.current().nextLong(1, 1_000_000_000_000L);
    relay.crashAfterSendOnce.set(false);
    // Earlier tests in this context may have left rows; send them so each test starts clean.
    while (relay.relayOnce() > 0) {
      // drain
    }
  }

  long place(int seats) {
    return given()
        .contentType(ContentType.JSON)
        .body("{\"showId\":" + show + ",\"seats\":" + seats + "}")
        .post("/orders")
        .then()
        .statusCode(201)
        .extract()
        .jsonPath()
        .getLong("id");
  }

  int sold() {
    List<Integer> seats = db.queryForList("SELECT seats FROM seats_sold WHERE show_id = ?", Integer.class, show);
    return seats.isEmpty() ? 0 : seats.get(0);
  }

  long unpublished(long orderId) {
    return db.queryForObject(
        "SELECT count(*) FROM outbox WHERE message_key = ? AND published_at IS NULL", Long.class, String.valueOf(orderId));
  }

  @Test
  void anOrderCommittedJustBeforeACrashStillHasItsEventSentAfterRestart() {
    long first = place(2);
    long second = place(3);

    // The process "dies" here: both orders are committed, nothing has been sent.
    assertThat(unpublished(first)).as("order %d's event is waiting in the outbox", first).isEqualTo(1);
    assertThat(unpublished(second)).isEqualTo(1);
    assertThat(sold()).isZero();

    // Back up: the first relay pass sends what the crash left behind.
    assertThat(relay.relayOnce()).isEqualTo(2);
    await().atMost(PATIENCE).untilAsserted(() -> assertThat(sold()).isEqualTo(5));
    assertThat(unpublished(first) + unpublished(second)).isZero();
  }

  @Test
  void aCrashAfterSendingAndBeforeMarkingResendsAndTheConsumerAppliesEachEventOnce() {
    long first = place(4);
    long second = place(1);

    relay.crashAfterSendOnce.set(true);
    assertThatThrownBy(relay::relayOnce).isInstanceOf(OutboxRelay.SimulatedCrash.class);
    // Kafka has both events, but the marks rolled back with the crash.
    await().atMost(PATIENCE).untilAsserted(() -> assertThat(sold()).isEqualTo(5));
    assertThat(unpublished(first) + unpublished(second)).isEqualTo(2);

    // Restart: the same two events go out again, with the same message ids.
    assertThat(relay.relayOnce()).isEqualTo(2);
    assertThat(unpublished(first) + unpublished(second)).isZero();
    await()
        .during(Duration.ofSeconds(3))
        .atMost(PATIENCE)
        .untilAsserted(() -> assertThat(sold()).as("each event applied once").isEqualTo(5));
  }

  @Test
  void aCancellationGoesThroughTheOutboxToo() {
    long order = place(6);
    relay.relayOnce();
    await().atMost(PATIENCE).untilAsserted(() -> assertThat(sold()).isEqualTo(6));

    given().post("/orders/" + order + "/cancel").then().statusCode(200);
    assertThat(unpublished(order)).isEqualTo(1);
    relay.relayOnce();
    await().atMost(PATIENCE).untilAsserted(() -> assertThat(sold()).isZero());
  }

  @Test
  void theOutboxEndpointReportsWhatIsWaiting() {
    place(1);
    given().get("/orders/outbox").then().statusCode(200).body("pending", org.hamcrest.Matchers.greaterThanOrEqualTo(1));
    relay.relayOnce();
    given().get("/orders/outbox").then().statusCode(200).body("pending", org.hamcrest.Matchers.equalTo(0));
  }
}
