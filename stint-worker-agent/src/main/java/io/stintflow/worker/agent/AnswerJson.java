package io.stintflow.worker.agent;

import com.fasterxml.jackson.databind.JsonNode;

import io.stintflow.wire.Json;

/** Reads the final text of an agent as the JSON object it must be; the text may come fenced in a code block. */
public final class AnswerJson {

    private AnswerJson() {
    }

    /** @throws AgentRuntimeException {@code UNREADABLE}, naming the runtime and never quoting the text */
    public static JsonNode parse(String text, String runtime) {
        String body = text == null ? "" : text.strip();
        if (body.startsWith("```")) {
            int open = body.indexOf('\n');
            int close = body.lastIndexOf("```");
            if (open > 0 && close > open) {
                body = body.substring(open + 1, close).strip();
            }
        }
        try {
            JsonNode node = Json.MAPPER.readTree(body);
            if (node != null && node.isObject()) {
                return node;
            }
        } catch (java.io.IOException e) {
            // falls through: the text is not JSON
        }
        throw new AgentRuntimeException(AgentRuntimeException.Reason.UNREADABLE,
                "the answer of " + runtime + " is not a JSON object");
    }
}
