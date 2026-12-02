package dev.kurtis.orders;

import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.stereotype.Component;

/**
 * A fault-injection seam: makes the next N messages fail as if a dependency were briefly
 * down. Always zero in production; the tests use it to prove retries and dead-lettering.
 */
@Component
public class TransientFaults {

  private final AtomicInteger remaining = new AtomicInteger();

  public void failNext(int times) {
    remaining.set(times);
  }

  public void clear() {
    remaining.set(0);
  }

  void maybeFail() {
    if (remaining.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
      throw new Failures.Transient("ledger briefly unavailable");
    }
  }
}
