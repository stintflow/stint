package io.stintflow.a2a;

import java.util.concurrent.CompletionStage;

import com.fasterxml.jackson.databind.JsonNode;

/** Answers an {@code input-required} task (SDD 4.8, RF4): the human review of 3a.4, or whatever the workflow listens on. */
@FunctionalInterface
public interface InputProvider {

    CompletionStage<JsonNode> answer(JsonNode question);

    /**
     * The human decides on the remote side (S.19: a card in Telegram): Stint does not answer, it waits for the remote task
     * to leave {@code input-required}, until the deadline of the instance.
     */
    InputProvider REMOTE = question -> {
        throw new UnsupportedOperationException("the remote agent decides; Stint does not answer");
    };
}
