package dev.kurtis.orders;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.ValidationMessage;
import java.io.InputStream;
import java.util.Set;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.json.JsonMapper;

/**
 * The contract between the two sides, checked from both ends with no broker: what the producer
 * writes must match the JSON Schema, and the consumer must accept exactly what the schema
 * accepts. If either side drifts, this fails before anything is deployed.
 */
class ContractTest {

  static JsonSchema schema;
  static JsonNode schemaJson;
  static final ObjectMapper JSON2 = new ObjectMapper();

  // APP_BUGS reaches this plain test too, so the planted contract drift is caught here.
  final OrderEventCodec codec =
      new OrderEventCodec(JsonMapper.builder().build(), new Bugs(System.getenv().getOrDefault("APP_BUGS", "")));

  @BeforeAll
  static void loadSchema() throws Exception {
    try (InputStream in = ContractTest.class.getResourceAsStream("/contracts/order-event.v1.schema.json")) {
      schemaJson = JSON2.readTree(in);
    }
    schema = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012).getSchema(schemaJson);
  }

  static Set<ValidationMessage> errors(String payload) throws Exception {
    return schema.validate(JSON2.readTree(payload));
  }

  @Test
  void producedMessagesMatchTheContract() throws Exception {
    for (String type : new String[] {OrderEvent.PLACED, OrderEvent.CANCELLED}) {
      String payload = codec.write(OrderEvent.of(type, 1001, 7, 2));
      assertThat(errors(payload)).as(payload).isEmpty();
    }
  }

  @Test
  void theSchemaExamplesAreValidAndReadByTheConsumer() throws Exception {
    assertThat(schemaJson.get("examples")).isNotEmpty();
    for (JsonNode example : schemaJson.get("examples")) {
      assertThat(errors(example.toString())).isEmpty();
      OrderEvent event = codec.read(example.toString());
      assertThat(event.orderId()).isEqualTo(example.get("orderId").asLong());
      assertThat(event.seats()).isEqualTo(example.get("seats").asInt());
      assertThat(event.type()).isEqualTo(example.get("type").asText());
    }
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "seats=0", "seats=11", "orderId=0", "orderId=\"1001\"", "type=\"OrderShipped\"",
        "schemaVersion=2", "messageId=null", "showId=null", "occurredAt=null"
      })
  void whatTheContractRejectsTheConsumerRejectsToo(String change) throws Exception {
    String field = change.substring(0, change.indexOf('='));
    String value = change.substring(change.indexOf('=') + 1);
    ObjectNode node = (ObjectNode) schemaJson.get("examples").get(0).deepCopy();
    if (value.equals("null")) {
      node.remove(field);
    } else {
      node.set(field, JSON2.readTree(value));
    }
    String payload = node.toString();

    assertThat(errors(payload)).as("schema accepts " + payload).isNotEmpty();
    assertThatThrownBy(() -> codec.read(payload)).isInstanceOf(Failures.Poison.class);
  }

  @Test
  void unknownFieldsAreIgnoredSoTheProducerCanAddOptionalOnes() throws Exception {
    ObjectNode node = (ObjectNode) schemaJson.get("examples").get(0).deepCopy();
    node.put("giftWrap", true);

    assertThat(errors(node.toString())).isEmpty();
    assertThat(codec.read(node.toString()).seats()).isEqualTo(2);
  }

  @Test
  void textThatIsNotJsonIsPoison() {
    assertThatThrownBy(() -> codec.read("not json")).isInstanceOf(Failures.Poison.class);
    assertThatThrownBy(() -> codec.read("[1, 2]")).isInstanceOf(Failures.Poison.class);
  }
}
