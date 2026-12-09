package dev.kurtis.orders;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import java.util.HashMap;
import java.util.Map;
import org.springframework.stereotype.Component;

/**
 * Carries a trace across the outbox: saved as a traceparent with the row, resumed by the relay
 * when it sends. Found by TracingTest: before this, the request and the consumer were two
 * unrelated traces, because the send happens after the request has finished.
 */
@Component
public class TraceCarry {

  private static final String HEADER = "traceparent";

  private final Tracer tracer;
  private final Propagator propagator;

  public TraceCarry(Tracer tracer, Propagator propagator) {
    this.tracer = tracer;
    this.propagator = propagator;
  }

  /** The current trace as a traceparent, or null outside any trace. */
  public String current() {
    Span span = tracer.currentSpan();
    if (span == null) {
      return null;
    }
    Map<String, String> carrier = new HashMap<>();
    propagator.inject(span.context(), carrier, Map::put);
    return carrier.get(HEADER);
  }

  /** A span for work done later on behalf of that trace (a new trace if there was none). */
  public Span resume(String traceparent, String name) {
    Span.Builder builder =
        traceparent == null
            ? tracer.spanBuilder()
            : propagator.extract(Map.of(HEADER, traceparent), (carrier, key) -> carrier.get(key));
    return builder.name(name).start();
  }

  public Tracer.SpanInScope inScope(Span span) {
    return tracer.withSpan(span);
  }
}
