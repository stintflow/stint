package io.stintflow.a2a;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * An A2A task as the engine needs it (SDD 4.8, RF4).
 *
 * @param state    submitted, working, input-required, completed, failed, rejected or canceled
 * @param data     the first DataPart of the first artifact, or {@code null}
 * @param question the DataPart of the status message when the task wants input, or {@code null}
 */
public record RemoteTask(String id, String state, JsonNode data, JsonNode question) {

    public static RemoteTask from(JsonNode task) {
        JsonNode artifacts = task.path("artifacts");
        JsonNode data = artifacts.isArray() && !artifacts.isEmpty() ? dataPart(artifacts.get(0).path("parts")) : null;
        JsonNode question = dataPart(task.path("status").path("message").path("parts"));
        return new RemoteTask(task.path("id").asText(), task.path("status").path("state").asText(), data, question);
    }

    private static JsonNode dataPart(JsonNode parts) {
        for (JsonNode part : parts) {
            if ("data".equals(part.path("kind").asText()) && part.has("data")) {
                return part.get("data");
            }
        }
        return null;
    }

    public boolean terminal() {
        return switch (state) {
            case "completed", "failed", "rejected", "canceled" -> true;
            default -> false;
        };
    }
}
