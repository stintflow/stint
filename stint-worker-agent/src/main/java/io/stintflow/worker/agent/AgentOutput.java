package io.stintflow.worker.agent;

import com.fasterxml.jackson.databind.JsonNode;

/** What a runtime brings back: the answer, the transcript for the blob store, the tokens it reports (0 when it does not). */
public record AgentOutput(JsonNode output, String transcript, long inputTokens, long outputTokens) {
}
