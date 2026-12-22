package io.stintflow.worker.agent;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.function.UnaryOperator;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;

import io.stintflow.wire.Json;

/** SDD 4.9, RF5, CA5: the consultant is called only after the attempts, at most maxCalls times, after the checkpoint, with a redacted history. */
class EscalationGateTest {

    final List<JsonNode> seenByConsultant = new ArrayList<>();
    final List<String> asked = new ArrayList<>();
    boolean approve = true;

    private EscalationGate gate(String when, int maxCalls, String checkpoint) {
        EscalationGate.Consultant consultant = history -> {
            seenByConsultant.add(history);
            return Json.obj().put("advice", "try the other module");
        };
        EscalationGate.Checkpoint approval = (id, task) -> {
            asked.add(id + "/" + task);
            return approve;
        };
        UnaryOperator<JsonNode> redactor = history -> {
            com.fasterxml.jackson.databind.node.ObjectNode copy = history.deepCopy();
            copy.put("secret", "[redacted]");
            return copy;
        };
        return new EscalationGate(new EscalationGate.Spec(when, "consultant", maxCalls, checkpoint), consultant, approval,
                redactor);
    }

    private static JsonNode history() {
        return Json.obj().put("goal", "fix the build").put("secret", "SECRET-CONTENT");
    }

    @Test
    void while_attempts_remain_the_consultant_is_not_called() {
        EscalationGate gate = gate("attemptsExhausted", 1, null);

        EscalationGate.Outcome outcome = gate.consider("t1", 1, 3, history(), false);

        assertThat(outcome).isInstanceOf(EscalationGate.NotYet.class);
        assertThat(seenByConsultant).isEmpty();
    }

    @Test
    void after_the_last_attempt_the_consultant_gets_the_redacted_history_and_answers_with_guidance() {
        EscalationGate gate = gate("attemptsExhausted", 1, null);

        EscalationGate.Outcome outcome = gate.consider("t1", 3, 3, history(), false);

        assertThat(outcome).isInstanceOf(EscalationGate.Guidance.class);
        assertThat(((EscalationGate.Guidance) outcome).advice().path("advice").asText()).isEqualTo("try the other module");
        assertThat(seenByConsultant.get(0).toString()).doesNotContain("SECRET-CONTENT");
        assertThat(seenByConsultant.get(0).path("goal").asText()).isEqualTo("fix the build");
    }

    @Test
    void the_calls_limit_is_per_task() {
        EscalationGate gate = gate("attemptsExhausted", 1, null);

        gate.consider("t1", 3, 3, history(), false);
        EscalationGate.Outcome again = gate.consider("t1", 3, 3, history(), false);
        EscalationGate.Outcome other = gate.consider("t2", 3, 3, history(), false);

        assertThat(again).isInstanceOf(EscalationGate.Refused.class);
        assertThat(((EscalationGate.Refused) again).reason()).isEqualTo("max-calls");
        assertThat(other).isInstanceOf(EscalationGate.Guidance.class);
        assertThat(seenByConsultant).hasSize(2);
    }

    @Test
    void the_checkpoint_is_waited_for_before_the_paid_call_and_a_denial_stops_it() {
        EscalationGate gate = gate("attemptsExhausted", 2, "approve-consultant");
        approve = false;

        EscalationGate.Outcome denied = gate.consider("t1", 3, 3, history(), false);
        approve = true;
        EscalationGate.Outcome granted = gate.consider("t1", 3, 3, history(), false);

        assertThat(denied).isInstanceOf(EscalationGate.Refused.class);
        assertThat(((EscalationGate.Refused) denied).reason()).isEqualTo("checkpoint-denied");
        assertThat(granted).isInstanceOf(EscalationGate.Guidance.class);
        assertThat(asked).containsExactly("approve-consultant/t1", "approve-consultant/t1");
        assertThat(seenByConsultant).as("a denied checkpoint never reaches the consultant").hasSize(1);
    }

    @Test
    void on_uncertainty_the_consultant_may_be_called_before_the_attempts_end() {
        EscalationGate uncertain = gate("uncertainty", 1, null);
        EscalationGate exhausted = gate("attemptsExhausted", 1, null);

        assertThat(uncertain.consider("t1", 1, 3, history(), true)).isInstanceOf(EscalationGate.Guidance.class);
        assertThat(uncertain.consider("t2", 1, 3, history(), false)).isInstanceOf(EscalationGate.NotYet.class);
        assertThat(exhausted.consider("t3", 1, 3, history(), true)).as("uncertainty alone does not trigger attemptsExhausted")
                .isInstanceOf(EscalationGate.NotYet.class);
    }

    @Test
    void a_consultant_that_fails_is_reported_as_refused_not_thrown() {
        EscalationGate gate = new EscalationGate(new EscalationGate.Spec("attemptsExhausted", "consultant", 1, null), history -> {
            throw new IllegalStateException("down");
        }, (id, task) -> true, h -> h);

        EscalationGate.Outcome outcome = gate.consider("t1", 3, 3, history(), false);

        assertThat(outcome).isInstanceOf(EscalationGate.Refused.class);
        assertThat(((EscalationGate.Refused) outcome).reason()).isEqualTo("consultant-failed");
    }
}
