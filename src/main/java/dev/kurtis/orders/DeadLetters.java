package dev.kurtis.orders;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/** Keeps every dead-lettered message, with the reason it failed, for someone to inspect. */
@RestController
public class DeadLetters {

  private final JdbcTemplate db;

  public DeadLetters(JdbcTemplate db) {
    this.db = db;
  }

  @KafkaListener(topics = KafkaSetup.DEAD_LETTERS, groupId = "dead-letter-log")
  public void on(ConsumerRecord<String, String> record) {
    Header reason = record.headers().lastHeader(KafkaHeaders.DLT_EXCEPTION_MESSAGE);
    db.update(
        "INSERT INTO dead_letters (message_key, payload, reason) VALUES (?, ?, ?)",
        record.key(),
        record.value(),
        reason == null ? null : new String(reason.value(), StandardCharsets.UTF_8));
  }

  @GetMapping("/dead-letters")
  public List<Map<String, Object>> list() {
    return db.queryForList(
        "SELECT id, message_key, payload, reason, received_at FROM dead_letters ORDER BY id DESC LIMIT 100");
  }
}
