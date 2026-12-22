package io.stintflow.cli;

import static io.stintflow.cli.CliTest.stint;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** SDD 4.9, RF1, RF4, RF5, RF8, CA2, CA4: subagents, fan-out and escalation declared in the contract and checked by verify and diff. */
class SubagentsContractTest {

    private static final String SEND = "../examples/stint-example-send-report/src/main/resources/stint/workflows";
    private static final String ARCHIVE = "../examples/stint-example-archive-report/src/main/resources/stint/workflows";
    private static final String ADR = "../examples/stint-example-product-meeting/src/main/resources/stint/workflows/architecture-adr.yaml";

    @TempDir
    Path dir;

    private Path contract(String name, String participants) throws IOException {
        Files.writeString(dir.resolve("adr.json"), "{\"type\":\"object\"}");
        Files.writeString(dir.resolve("note.json"), "{\"type\":\"object\"}");
        return Files.writeString(dir.resolve(name), """
                choreography: 1
                domain: reports
                version: 1.0.0
                publishes:
                  - type: io.stintflow.reports.report-sent.v1
                    producedBy: ['reports:send-report']
                  - type: io.stintflow.reports.adr-drafted.v1
                    schema: adr.json
                    producedBy: [dev]
                consumes:
                  - type: io.stintflow.reports.report-sent.v1
                participants:
                  - {id: 'reports:send-report', kind: workflow}
                  - {id: 'archive:archive-report', kind: workflow}
                  - {id: consultant, kind: agent, harness: {runtimes: [claude-code], ceiling: internal}}
                %s
                """.formatted(participants.indent(2).stripTrailing()));
    }

    private static final String DEV = """
            - id: dev
              kind: agent
              harness:
                runtimes: [openai-compatible]
                model: models.dev
                ceiling: confidential
                budget: 1000
              tools: {inline: [read, 'write(src/**)', 'shell(mvn)']}
              subagents:
                - id: helper
                  role: mechanical
                  runtime: openai-compatible
                  model: models.helper
                  tools: [read]
                  ceiling: internal
                  budget: 400
                  maxCalls: 6
                  produces: {schema: note.json}
              escalation: {when: attemptsExhausted, to: consultant, maxCalls: 1, checkpoint: approve-consultant}
            """;

    private CliTest.Run verify(Path file, String... definitions) {
        List<String> args = new java.util.ArrayList<>(List.of("contract", "verify", "--json", file.toString()));
        args.addAll(List.of(definitions.length == 0 ? new String[] {SEND, ARCHIVE} : definitions));
        return stint(args.toArray(String[]::new));
    }

    private static List<String> rules(CliTest.Run run) {
        return run.json().get("diagnostics").findValuesAsText("rule");
    }

    @Test
    void a_dev_with_a_helper_and_an_escalation_is_clean() throws IOException {
        CliTest.Run run = verify(contract("c.yaml", DEV));

        assertThat(rules(run)).as(run.out() + run.err()).doesNotContain("subagent-tool-outside-parent",
                "subagent-ceiling-above-parent", "subagent-depth", "subagent-budget-over-parent", "escalation-unknown-target",
                "invalid-contract");
        assertThat(stint("contract", "hash", contract("h.yaml", DEV).toString()).exit()).isZero();
    }

    /** CA2 */
    @Test
    void a_subagent_with_a_tool_its_parent_does_not_have_is_an_error() throws IOException {
        Path file = contract("c.yaml", DEV.replace("tools: [read]", "tools: [read, 'shell(rm)']"));

        assertThat(rules(verify(file))).contains("subagent-tool-outside-parent");
    }

    @Test
    void a_subagent_with_a_ceiling_above_its_parent_is_an_error() throws IOException {
        Path file = contract("c.yaml", DEV.replace("ceiling: internal\n      budget", "ceiling: restricted\n      budget"));

        assertThat(rules(verify(file))).contains("subagent-ceiling-above-parent");
    }

    @Test
    void a_subagent_with_a_subagent_is_an_error_of_depth() throws IOException {
        Path file = contract("c.yaml", DEV.replace("maxCalls: 6\n", "maxCalls: 6\n      subagents: [{id: grand, role: x, runtime: codex, tools: [read], maxCalls: 1}]\n"));

        assertThat(rules(verify(file))).contains("subagent-depth");
    }

    @Test
    void the_subagent_budgets_may_not_add_up_to_more_than_the_parent_budget() throws IOException {
        Path file = contract("c.yaml", DEV.replace("budget: 400", "budget: 1400"));

        assertThat(rules(verify(file))).contains("subagent-budget-over-parent");
    }

    @Test
    void subagents_on_a_workflow_are_an_error() throws IOException {
        Path file = contract("c.yaml", DEV + "\n- {id: w, kind: workflow, subagents: [{id: a, role: r, runtime: codex, tools: [read], maxCalls: 1}]}\n");

        assertThat(rules(verify(file))).contains("subagents-outside-agent");
    }

    @Test
    void an_escalation_to_a_participant_that_does_not_exist_is_an_error() throws IOException {
        Path file = contract("c.yaml", DEV.replace("to: consultant", "to: nobody"));

        assertThat(rules(verify(file))).contains("escalation-unknown-target");
    }

    /** CA4: the workflow and the contract must agree on the concurrency. */
    @Test
    void the_fanout_must_match_the_concurrency_of_the_workflow() throws IOException {
        String ok = "- {id: 'examples:architecture-adr', kind: workflow, fanout: {concurrency: 3, join: all}}\n";
        String off = "- {id: 'examples:architecture-adr', kind: workflow, fanout: {concurrency: 2, join: all}}\n";

        assertThat(rules(verify(contract("ok.yaml", ok), ADR))).doesNotContain("fanout-mismatch");
        CliTest.Run run = verify(contract("off.yaml", off), ADR);
        assertThat(run.json().get("diagnostics")).filteredOn(d -> d.get("rule").asText().equals("fanout-mismatch"))
                .singleElement().satisfies(d -> assertThat(d.get("message").asText()).contains("2").contains("3"));
    }

    @Test
    void a_fanout_with_no_workflow_to_check_it_against_is_a_warning() throws IOException {
        Path file = contract("c.yaml", DEV.replace("tools: {inline", "fanout: {concurrency: 2, join: 'quorum(2)'}\n  tools: {inline"));

        assertThat(rules(verify(file))).contains("fanout-unchecked");
    }

    @Test
    void diff_asks_for_review_when_the_helpers_the_calls_or_the_escalation_grow() throws IOException {
        Path before = contract("before.yaml", DEV);
        Path moreCalls = contract("calls.yaml", DEV.replace("maxCalls: 6", "maxCalls: 20"));
        Path moreEscalations = contract("esc.yaml", DEV.replace("maxCalls: 1,", "maxCalls: 5,"));
        Path newHelper = contract("new.yaml", DEV.replace("maxCalls: 6\n", "maxCalls: 6\n    - id: second\n      role: r\n      runtime: codex\n      tools: [read]\n      maxCalls: 1\n"));
        Path fewer = contract("fewer.yaml", DEV.replace("maxCalls: 6", "maxCalls: 2"));

        for (Path wider : List.of(moreCalls, moreEscalations, newHelper)) {
            CliTest.Run run = stint("contract", "diff", "--json", before.toString(), wider.toString());
            assertThat(run.json().get("changes")).as(wider.getFileName().toString()).extracting(c -> c.get("kind").asText())
                    .contains("review");
        }
        assertThat(stint("contract", "diff", "--json", before.toString(), fewer.toString()).json().get("changes"))
                .extracting(c -> c.get("kind").asText()).doesNotContain("review");
    }

    @Test
    void a_malformed_block_is_refused_with_its_name() throws IOException {
        for (String bad : List.of("subagents: helper", "fanout: {concurrency: 0, join: all}", "fanout: {concurrency: 2, join: some}",
                "escalation: {when: sometimes, to: consultant, maxCalls: 1}")) {
            String agent = "- id: dev\n  kind: agent\n  " + bad + "\n";
            CliTest.Run run = stint("contract", "verify", contract("bad.yaml", agent).toString(), SEND, ARCHIVE);

            assertThat(run.exit()).as(bad).isEqualTo(1);
            assertThat(run.err() + run.out()).as(bad).containsAnyOf("subagents", "fanout", "escalation");
        }
    }
}
