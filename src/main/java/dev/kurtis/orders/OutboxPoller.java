package dev.kurtis.orders;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Runs the relay on a short fixed delay. Off with app.outbox.poll=false, so the crash tests
 * can run passes by hand at the exact moments they need.
 */
@Component
@EnableScheduling
@ConditionalOnProperty(name = "app.outbox.poll", havingValue = "true", matchIfMissing = true)
public class OutboxPoller {

  private final OutboxRelay relay;

  public OutboxPoller(OutboxRelay relay) {
    this.relay = relay;
  }

  @Scheduled(fixedDelayString = "${app.outbox.poll-ms:100}")
  void poll() {
    try {
      // Drain: keep going while full batches come back.
      while (relay.relayOnce() == OutboxRelay.BATCH) {
        // next batch
      }
    } catch (RuntimeException e) {
      relay.logFailure(e);
    }
  }
}
