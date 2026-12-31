package io.stintflow.cli;

import static io.stintflow.cli.CliTest.stint;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** SDD 4.6, RF1, RF5 and RF6: how a participant is brought up, declared in the contract. */
class ActivationContractTest {

    private static final String SEND = "../examples/stint-example-send-report/src/main/resources/stint/workflows";
    private static final String ARCHIVE = "../examples/stint-example-archive-report/src/main/resources/stint/workflows";

    @TempDir
    Path dir;

    private Path contract(String name, String dev) throws IOException {
        return Files.writeString(dir.resolve(name), """
                choreography: 1
                domain: reports
                version: 1.0.0
                publishes:
                  - type: io.stintflow.reports.report-sent.v1
                    producedBy: ['reports:send-report']
                consumes:
                  - type: io.stintflow.reports.report-sent.v1
                participants:
                  - {id: 'reports:send-report', kind: workflow}
                  - {id: 'archive:archive-report', kind: workflow}
                %s
                """.formatted(dev.indent(2).stripTrailing()));
    }

    private static java.util.List<String> rules(CliTest.Run run) {
        return run.json().get("diagnostics").findValuesAsText("rule");
    }

    private CliTest.Run verify(Path file) {
        return stint("contract", "verify", "--json", file.toString(), SEND, ARCHIVE);
    }

    /** RF1: lazy by default; the three forms are accepted. */
    @Test
    void activation_budget_and_prewarm_are_declared_per_participant() throws IOException {
        Path file = contract("c.yaml", "- {id: dev, kind: agent, activation: warm, budget: 3, prewarm: next}\n");

        assertThat(rules(verify(file))).doesNotContain("invalid-contract");
        assertThat(stint("contract", "hash", file.toString()).exit()).isZero();
    }

    @Test
    void an_unknown_activation_a_bad_budget_or_a_bad_prewarm_refuses_the_contract() throws IOException {
        for (String bad : new String[] {"activation: hot", "budget: 0", "budget: many", "prewarm: always"}) {
            Path file = contract("bad.yaml", "- {id: dev, kind: agent, " + bad + "}\n");

            CliTest.Run run = stint("contract", "verify", file.toString(), SEND, ARCHIVE);

            assertThat(run.exit()).as(bad).isEqualTo(1);
            assertThat(run.out() + run.err()).as(bad).contains(bad.split(":")[0]);
        }
    }

    /** RF5: a participant that stays up without a ceiling costs without limit. */
    @Test
    void warm_or_eager_without_a_budget_is_reported() throws IOException {
        Path warm = contract("warm.yaml", "- {id: dev, kind: agent, activation: warm}\n");
        Path lazy = contract("lazy.yaml", "- {id: dev, kind: agent}\n");

        assertThat(rules(verify(warm))).contains("activation-without-budget");
        assertThat(rules(verify(lazy))).doesNotContain("activation-without-budget");
    }

    /** Only a lazy participant starts per invoke, so prewarm only makes sense there. */
    @Test
    void prewarm_on_a_participant_that_is_not_lazy_is_reported() throws IOException {
        Path file = contract("c.yaml", "- {id: dev, kind: agent, activation: eager, budget: 2, prewarm: next}\n");

        assertThat(rules(verify(file))).contains("prewarm-without-lazy");
    }

    /** What stays up costs money: more of it asks for a review, less does not. */
    @Test
    void diff_asks_for_review_when_more_capacity_is_kept_up() throws IOException {
        Path before = contract("before.yaml", "- {id: dev, kind: agent, budget: 2}\n");
        Path warm = contract("warm.yaml", "- {id: dev, kind: agent, activation: warm, budget: 2}\n");
        Path bigger = contract("bigger.yaml", "- {id: dev, kind: agent, budget: 5}\n");
        Path smaller = contract("smaller.yaml", "- {id: dev, kind: agent, budget: 1}\n");

        assertThat(stint("contract", "diff", "--json", before.toString(), warm.toString()).json().get("changes")
                .findValuesAsText("kind")).contains("review");
        assertThat(stint("contract", "diff", "--json", before.toString(), bigger.toString()).json().get("changes")
                .findValuesAsText("kind")).contains("review");
        assertThat(stint("contract", "diff", before.toString(), smaller.toString()).exit()).isZero();
    }

    @Test
    void the_activation_is_part_of_the_hash() throws IOException {
        Path a = contract("a.yaml", "- {id: dev, kind: agent, budget: 2}\n");
        Path b = contract("b.yaml", "- {id: dev, kind: agent, budget: 3}\n");

        assertThat(stint("contract", "hash", b.toString()).out()).isNotEqualTo(stint("contract", "hash", a.toString()).out());
    }
}
