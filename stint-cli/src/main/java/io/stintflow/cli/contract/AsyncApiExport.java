package io.stintflow.cli.contract;

import java.util.Map;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;

/** The contract as AsyncAPI 3.0.0 (SDD 4.2, RF5): one channel per fact type. */
public final class AsyncApiExport {

    private AsyncApiExport() {
    }

    public static ObjectNode of(Contract contract) {
        ObjectNode document = JsonNodeFactory.instance.objectNode();
        document.put("asyncapi", "3.0.0");
        document.putObject("info").put("title", contract.domain()).put("version", contract.version());
        document.put("defaultContentType", "application/json");
        ObjectNode channels = document.putObject("channels");
        ObjectNode operations = document.putObject("operations");
        ObjectNode messages = document.putObject("components").putObject("messages");
        add(contract.publishes(), "send", channels, operations, messages);
        add(contract.consumes(), "receive", channels, operations, messages);
        return document;
    }

    private static void add(Map<String, Contract.Fact> facts, String action, ObjectNode channels,
            ObjectNode operations, ObjectNode messages) {
        facts.forEach((type, fact) -> {
            if (!channels.has(type)) {
                ObjectNode channel = channels.putObject(type).put("address", type);
                channel.putObject("messages").putObject(type).put("$ref", "#/components/messages/" + type);
                messages.putObject(type).put("name", type);
            }
            if (fact.schema() != null) {
                ((ObjectNode) messages.get(type)).set("payload", fact.schema());
            }
            ObjectNode operation = operations.putObject(action + "." + type).put("action", action);
            operation.putObject("channel").put("$ref", "#/channels/" + type);
        });
    }
}
