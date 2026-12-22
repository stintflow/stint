package io.stintflow.a2a;

import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.stintflow.wire.Json;
import io.stintflow.worker.agent.OutputValidator;

/**
 * The A2A server of the Stint (SDD 4.8, RF5, CA5): a message becomes a fact of the domain only when its sender is a known
 * peer, the type is one declared for that producer, and the data fits the schema of the type. The peer's token is the one
 * handed out for the contract (RF11). Only {@code SendMessage} is served; the transport (HTTP route) is the caller's.
 */
public final class A2aServer {

    /** @param types the types this producer may publish, with their schemas */
    public record Producer(String id, Map<String, JsonNode> types) {
    }

    /** Where an admitted fact goes; {@code actor} is the producer (RF9). */
    @FunctionalInterface
    public interface FactSink {
        void accept(String type, JsonNode data, String actor, String messageId);
    }

    private final Map<String, Producer> producersByToken;
    private final FactSink sink;

    public A2aServer(Map<String, Producer> producersByToken, FactSink sink) {
        this.producersByToken = Map.copyOf(producersByToken);
        this.sink = sink;
    }

    public JsonNode handle(String bearer, JsonNode request) {
        Producer producer = bearer == null ? null : producersByToken.get(bearer);
        if (producer == null) {
            return error(request, -32001, "unauthorized");
        }
        if (!"SendMessage".equals(request.path("method").asText())) {
            return error(request, -32601, "method not found");
        }
        JsonNode message = request.path("params").path("message");
        JsonNode fact = null;
        for (JsonNode part : message.path("parts")) {
            if ("data".equals(part.path("kind").asText())) {
                fact = part.path("data");
                break;
            }
        }
        if (fact == null || !fact.path("type").isTextual() || !fact.has("data")) {
            return error(request, -32602, "a data part {type, data} is expected");
        }
        String type = fact.get("type").asText();
        JsonNode schema = producer.types().get(type);
        if (schema == null) {
            return error(request, -32001, type + " is not a type declared for " + producer.id());
        }
        List<String> violations = OutputValidator.violations(schema, fact.get("data"));
        if (!violations.isEmpty()) {
            return error(request, -32602, "the data of " + type + " does not fit its schema: " + String.join("; ", violations));
        }
        String messageId = message.path("messageId").asText();
        sink.accept(type, fact.get("data"), producer.id(), messageId);
        ObjectNode response = Json.obj().put("jsonrpc", "2.0");
        response.set("id", request.get("id"));
        ObjectNode task = response.putObject("result");
        task.put("id", "task-" + messageId).put("kind", "task");
        task.putObject("status").put("state", "completed");
        return response;
    }

    private static JsonNode error(JsonNode request, int code, String message) {
        ObjectNode response = Json.obj().put("jsonrpc", "2.0");
        response.set("id", request.get("id"));
        response.putObject("error").put("code", code).put("message", message);
        return response;
    }
}
