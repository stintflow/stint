package io.stintflow.a2a;

import java.util.concurrent.CompletionStage;

import com.fasterxml.jackson.databind.JsonNode;

/** Answers an {@code input-required} task (SDD 4.8, RF4): the human review of 3a.4, or whatever the workflow listens on. */
@FunctionalInterface
public interface InputProvider {

    CompletionStage<JsonNode> answer(JsonNode question);
}
