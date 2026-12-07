package dev.kurtis.orders;

import java.util.Arrays;
import java.util.Set;
import java.util.stream.Collectors;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Planted bugs, switched on with app.bugs (or APP_BUGS). Each is a classic event-driven
 * mistake, and CI proves each is caught by exactly the tests written for it.
 */
@Component
public class Bugs {

  /** The consumer doesn't record processed messages, so a redelivery is applied twice. */
  public static final String NO_DEDUPE = "no-dedupe";

  /** Failures are logged and dropped instead of dead-lettered: bad messages vanish. */
  public static final String NO_DLT = "no-dlt";

  /** A transient failure isn't retried: the message is dead-lettered on its first hiccup. */
  public static final String NO_RETRY = "no-retry";

  /** The producer renames orderId to id, breaking the contract consumers rely on. */
  public static final String CONTRACT_DRIFT = "contract-drift";

  /**
   * No outbox: the order commits, then its event is sent with nothing kept to retry it. A
   * broker that's down, or a crash, at that moment loses the event for good.
   */
  public static final String DUAL_WRITE = "dual-write";

  public static final Set<String> KNOWN = Set.of(NO_DEDUPE, NO_DLT, NO_RETRY, CONTRACT_DRIFT, DUAL_WRITE);

  private final Set<String> on;

  public Bugs(@Value("${app.bugs:}") String bugs) {
    on =
        Arrays.stream(bugs.split(","))
            .map(String::trim)
            .filter(name -> !name.isEmpty())
            .collect(Collectors.toUnmodifiableSet());
    for (String name : on) {
      if (!KNOWN.contains(name)) {
        throw new IllegalArgumentException("Unknown bug '" + name + "'. Known: " + KNOWN);
      }
    }
  }

  public boolean on(String name) {
    return on.contains(name);
  }
}
