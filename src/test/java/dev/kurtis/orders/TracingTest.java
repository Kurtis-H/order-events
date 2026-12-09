package dev.kurtis.orders;

import static io.restassured.RestAssured.given;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.restassured.RestAssured;
import io.restassured.http.ContentType;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Collectors;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;

/**
 * One order should be one trace: the HTTP request, the Kafka send and the consumer that
 * applies the event. The outbox makes that hard on purpose, since the send happens later, on
 * the relay's thread, after the request has finished.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import({Containers.class, TracingTest.Spans.class})
class TracingTest {

  @TestConfiguration(proxyBeanMethods = false)
  static class Spans {
    @Bean
    InMemorySpanExporter spans() {
      return InMemorySpanExporter.create();
    }
  }

  private static final Duration PATIENCE = Duration.ofSeconds(30);

  @Autowired InMemorySpanExporter spans;

  @Value("${local.server.port}")
  int port;

  @BeforeEach
  void setUp() {
    RestAssured.port = port;
  }

  @Test
  void anOrderIsOneTraceFromTheRequestToTheConsumer() {
    long show = ThreadLocalRandom.current().nextLong(1, 1_000_000_000_000L);
    given()
        .contentType(ContentType.JSON)
        .body("{\"showId\":" + show + ",\"seats\":2}")
        .post("/orders")
        .then()
        .statusCode(201);

    await()
        .atMost(PATIENCE)
        .untilAsserted(
            () -> {
              List<SpanData> all = spans.getFinishedSpanItems();
              SpanData request =
                  all.stream()
                      .filter(s -> s.getKind() == SpanKind.SERVER && s.getName().contains("/orders"))
                      .filter(s -> "POST".equals(method(s)))
                      .reduce((a, b) -> b)
                      .orElseThrow(() -> new AssertionError("no server span for POST /orders yet"));
              List<SpanData> trace =
                  all.stream().filter(s -> s.getTraceId().equals(request.getTraceId())).toList();
              assertThat(kinds(trace))
                  .as("spans in the request's trace: %s; consumer spans elsewhere: %s", describe(trace), consumers(all))
                  .contains(SpanKind.PRODUCER, SpanKind.CONSUMER);
              // By topic: a message that fails is also sent to and read from orders.DLT, in the
              // same trace (seen with the contract-drift bug on).
              SpanData send = only(trace, SpanKind.PRODUCER, "orders send");
              SpanData receive = only(trace, SpanKind.CONSUMER, "orders process");
              assertThat(receive.getParentSpanId()).as("the consumer's parent is the send").isEqualTo(send.getSpanId());
            });
  }

  private static String method(SpanData s) {
    String m = s.getAttributes().get(io.opentelemetry.api.common.AttributeKey.stringKey("http.request.method"));
    if (m == null) {
      m = s.getAttributes().get(io.opentelemetry.api.common.AttributeKey.stringKey("method"));
    }
    return m == null ? (s.getName().toUpperCase().contains("POST") ? "POST" : "") : m;
  }

  private static List<SpanKind> kinds(List<SpanData> trace) {
    return trace.stream().map(SpanData::getKind).toList();
  }

  private static SpanData only(List<SpanData> trace, SpanKind kind, String name) {
    List<SpanData> found =
        trace.stream().filter(s -> s.getKind() == kind && s.getName().equals(name)).toList();
    assertThat(found).as("%s '%s' spans in the trace: %s", kind, name, describe(trace)).hasSize(1);
    return found.get(0);
  }

  private static String describe(List<SpanData> spans) {
    return spans.stream().map(s -> s.getKind() + " " + s.getName()).collect(Collectors.joining(", "));
  }

  private static String consumers(List<SpanData> all) {
    return all.stream()
        .filter(s -> s.getKind() == SpanKind.CONSUMER)
        .map(s -> s.getName() + " in trace " + s.getTraceId().substring(0, 8))
        .collect(Collectors.joining(", "));
  }
}
