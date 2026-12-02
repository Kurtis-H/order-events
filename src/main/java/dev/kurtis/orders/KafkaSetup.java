package dev.kurtis.orders;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;
import tools.jackson.databind.json.JsonMapper;

@Configuration
public class KafkaSetup {

  public static final String ORDERS = "orders";
  public static final String DEAD_LETTERS = "orders.DLT";

  /** Retries for a transient failure, 200 ms apart, before the message is dead-lettered. */
  public static final long RETRIES = 3;

  private static final Logger log = LoggerFactory.getLogger(KafkaSetup.class);

  @Bean
  NewTopic ordersTopic() {
    return TopicBuilder.name(ORDERS).partitions(1).build();
  }

  @Bean
  NewTopic deadLetterTopic() {
    return TopicBuilder.name(DEAD_LETTERS).partitions(1).build();
  }

  @Bean
  OrderEventCodec codec(JsonMapper json, Bugs bugs) {
    return new OrderEventCodec(json, bugs);
  }

  /**
   * Transient failures are retried; poison messages and anything still failing after the
   * retries go to the dead-letter topic, so one bad message never blocks the ones behind it.
   */
  @Bean
  DefaultErrorHandler errorHandler(KafkaTemplate<String, String> template, Bugs bugs) {
    ConsumerRecordRecoverer recoverer =
        bugs.on(Bugs.NO_DLT)
            ? (record, e) -> log.warn("dropping message at offset {}: {}", record.offset(), e.getMessage())
            : new DeadLetterPublishingRecoverer(
                template, (record, e) -> new TopicPartition(DEAD_LETTERS, -1));
    DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, new FixedBackOff(200L, RETRIES));
    handler.addNotRetryableExceptions(Failures.Poison.class);
    if (bugs.on(Bugs.NO_RETRY)) {
      handler.addNotRetryableExceptions(Failures.Transient.class);
    }
    return handler;
  }
}
