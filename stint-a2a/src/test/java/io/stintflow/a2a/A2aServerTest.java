package io.stintflow.a2a;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;

import io.stintflow.wire.Json;

/** SDD 4.8, RF5, CA5: the server admits a fact only from a producer declared for that type, with data that fits the schema. */
class A2aServerTest {

    private static final JsonNode SCHEMA = Json.read(("{\"type\":\"object\",\"required\":[\"conflict\"],"
            + "\"properties\":{\"conflict\":{\"type\":\"string\"}}}").getBytes(StandardCharsets.UTF_8));
    private static final String TYPE = "io.stintflow.architecture.conflict-detected.v1";

    final List<String> accepted = new ArrayList<>();

    private A2aServer server() {
        return new A2aServer(Map.of("peer-token", new A2aServer.Producer("ops-claw", Map.of(TYPE, SCHEMA))),
                (type, data, actor, messageId) -> accepted.add(type + "|" + actor + "|" + messageId));
    }

    private static JsonNode send(String type, String dataJson) {
        JsonNode data = Json.read(dataJson.getBytes(StandardCharsets.UTF_8));
        var request = Json.obj().put("jsonrpc", "2.0").put("id", 1).put("method", "SendMessage");
        var message = request.putObject("params").putObject("message");
        message.put("messageId", "m-1").put("role", "user");
        var part = message.putArray("parts").addObject().put("kind", "data").putObject("data");
        part.put("type", type);
        part.set("data", data);
        return request;
    }

    @Test
    void a_declared_type_with_valid_data_becomes_a_fact_with_the_actor() {
        JsonNode response = server().handle("peer-token", send(TYPE, "{\"conflict\":\"c-1\"}"));

        assertThat(response.path("result").path("status").path("state").asText()).isEqualTo("completed");
        assertThat(accepted).containsExactly(TYPE + "|ops-claw|m-1");
    }

    /** CA5 */
    @Test
    void a_type_not_declared_for_the_producer_is_refused() {
        JsonNode response = server().handle("peer-token", send("io.stintflow.other.thing.v1", "{\"conflict\":\"c-1\"}"));

        assertThat(response.path("error").path("message").asText()).contains("io.stintflow.other.thing.v1");
        assertThat(accepted).isEmpty();
    }

    @Test
    void data_outside_the_schema_is_refused_without_its_content() {
        JsonNode response = server().handle("peer-token", send(TYPE, "{\"conflict\":9,\"x\":\"SECRET\"}"));

        assertThat(response.path("error").path("message").asText()).contains("$.conflict").doesNotContain("SECRET");
        assertThat(accepted).isEmpty();
    }

    @Test
    void an_unknown_token_is_refused_before_anything_is_read() {
        JsonNode response = server().handle("stolen", send(TYPE, "{\"conflict\":\"c-1\"}"));

        assertThat(response.path("error").path("code").asInt()).isEqualTo(-32001);
        assertThat(accepted).isEmpty();
    }

    @Test
    void a_message_without_a_data_part_and_an_unknown_method_are_errors() {
        var noData = Json.obj().put("jsonrpc", "2.0").put("id", 2).put("method", "SendMessage");
        noData.putObject("params").putObject("message").putArray("parts").addObject().put("kind", "text").put("text", "hi");
        var unknown = Json.obj().put("jsonrpc", "2.0").put("id", 3).put("method", "Frobnicate");

        assertThat(server().handle("peer-token", noData).has("error")).isTrue();
        assertThat(server().handle("peer-token", unknown).path("error").path("code").asInt()).isEqualTo(-32601);
    }
}
