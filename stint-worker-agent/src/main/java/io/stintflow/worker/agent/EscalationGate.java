package io.stintflow.worker.agent;

import java.util.HashMap;
import java.util.Map;
import java.util.function.UnaryOperator;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * Escalation to a consultant (SDD 4.9, RF5): {@code when: attemptsExhausted | uncertainty}, at most {@code maxCalls} per
 * task, after the human checkpoint when the contract names one, and with the history already redacted — the consultant
 * is a paid, external participant. A denied checkpoint and a failed consultant are outcomes, not exceptions; the
 * task goes back to the workflow, which restarts it with the guidance.
 */
public final class EscalationGate {

    public record Spec(String when, String to, int maxCalls, String checkpoint) {
    }

    /** The consultant: gets the redacted history, answers with guidance shaped by its schema. */
    @FunctionalInterface
    public interface Consultant {
        JsonNode advise(JsonNode history);
    }

    /** The human approval before a paid call; {@code true} when granted. */
    @FunctionalInterface
    public interface Checkpoint {
        boolean approved(String checkpoint, String task);
    }

    public sealed interface Outcome permits NotYet, Guidance, Refused {
    }

    /** The trigger has not been reached. */
    public record NotYet() implements Outcome {
    }

    public record Guidance(JsonNode advice) implements Outcome {
    }

    /** @param reason max-calls, checkpoint-denied or consultant-failed */
    public record Refused(String reason) implements Outcome {
    }

    private final Spec spec;
    private final Consultant consultant;
    private final Checkpoint checkpoint;
    private final UnaryOperator<JsonNode> redactor;
    private final Map<String, Integer> used = new HashMap<>();

    public EscalationGate(Spec spec, Consultant consultant, Checkpoint checkpoint, UnaryOperator<JsonNode> redactor) {
        this.spec = spec;
        this.consultant = consultant;
        this.checkpoint = checkpoint;
        this.redactor = redactor;
    }

    public synchronized Outcome consider(String task, int attempt, int maxAttempts, JsonNode history, boolean uncertain) {
        boolean triggered = spec.when().equals("uncertainty") ? uncertain : attempt >= maxAttempts;
        if (!triggered) {
            return new NotYet();
        }
        if (used.getOrDefault(task, 0) >= spec.maxCalls()) {
            return new Refused("max-calls");
        }
        if (spec.checkpoint() != null && !checkpoint.approved(spec.checkpoint(), task)) {
            return new Refused("checkpoint-denied");
        }
        used.merge(task, 1, Integer::sum);
        try {
            return new Guidance(consultant.advise(redactor.apply(history)));
        } catch (RuntimeException e) {
            return new Refused("consultant-failed");
        }
    }
}
