package io.stintflow.cli;

import static io.stintflow.cli.CliTest.stint;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** SDD 4.7, RF1: the agent participant declares its harness — runtimes, model, network, ceiling — and the contract checks it. */
class HarnessContractTest {

    private static final String SEND = "../examples/stint-example-send-report/src/main/resources/stint/workflows";
    private static final String ARCHIVE = "../examples/stint-example-archive-report/src/main/resources/stint/workflows";

    @TempDir
    Path dir;

    private Path contract(String name, String agent, boolean schema) throws IOException {
        Files.writeString(dir.resolve("adr.json"), "{\"type\":\"object\"}");
        return Files.writeString(dir.resolve(name), """
                choreography: 1
                domain: reports
                version: 1.0.0
                publishes:
                  - type: io.stintflow.reports.report-sent.v1
                    producedBy: ['reports:send-report']
                  - type: io.stintflow.reports.adr-drafted.v1
                    %s
                    producedBy: [dev]
                consumes:
                  - type: io.stintflow.reports.report-sent.v1
                participants:
                  - {id: 'reports:send-report', kind: workflow}
                  - {id: 'archive:archive-report', kind: workflow}
                %s
                """.formatted(schema ? "schema: adr.json" : "", agent.indent(2).stripTrailing()));
    }

    private static final String DEV = """
            - id: dev
              kind: agent
              harness:
                runtimes: [claude-code, codex]
                model: models.dev
                network: none
                ceiling: confidential
              tools: {inline: [read, 'write(docs/adr/**)']}
            """;

    private CliTest.Run verify(Path file) {
        return stint("contract", "verify", "--json", file.toString(), SEND, ARCHIVE);
    }

    private static List<String> rules(CliTest.Run run) {
        return run.json().get("diagnostics").findValuesAsText("rule");
    }

    @Test
    void an_agent_declares_runtimes_model_network_and_ceiling() throws IOException {
        Path file = contract("c.yaml", DEV, true);

        CliTest.Run run = verify(file);

        assertThat(rules(run)).as(run.out() + run.err()).doesNotContain("unknown-runtime", "harness-outside-agent",
                "agent-output-without-schema", "agent-without-ceiling", "invalid-contract");
        assertThat(stint("contract", "hash", file.toString()).exit()).isZero();
    }

    @Test
    void a_runtime_outside_the_known_ones_is_an_error_with_a_hint() throws IOException {
        Path file = contract("c.yaml", DEV.replace("codex", "skynet"), true);

        CliTest.Run run = verify(file);

        assertThat(run.json().get("diagnostics")).filteredOn(d -> d.get("rule").asText().equals("unknown-runtime"))
                .singleElement().satisfies(d -> {
                    assertThat(d.get("message").asText()).contains("skynet");
                    assertThat(d.get("fixHint").asText()).contains("claude-code");
                });
    }

    @Test
    void a_harness_on_a_workflow_is_an_error() throws IOException {
        Path file = contract("c.yaml", DEV + "\n- {id: 'x', kind: workflow, harness: {runtimes: [codex], ceiling: internal}}\n",
                true);

        assertThat(rules(verify(file))).contains("harness-outside-agent");
    }

    /** RF1: the schema of what the agent produces is mandatory — the harness has nothing to validate against without it. */
    @Test
    void the_fact_an_agent_produces_needs_a_schema() throws IOException {
        Path file = contract("c.yaml", DEV, false);

        assertThat(rules(verify(file))).contains("agent-output-without-schema");
    }

    @Test
    void an_agent_without_a_ceiling_is_warned_because_it_would_take_any_level() throws IOException {
        Path file = contract("c.yaml", DEV.replace("    ceiling: confidential\n", ""), true);

        CliTest.Run run = verify(file);

        assertThat(run.json().get("diagnostics")).filteredOn(d -> d.get("rule").asText().equals("agent-without-ceiling"))
                .singleElement().satisfies(d -> assertThat(d.get("severity").asText()).isEqualToIgnoringCase("warning"));
    }

    @Test
    void diff_asks_for_review_when_the_harness_can_reach_more() throws IOException {
        Path before = contract("before.yaml", DEV, true);
        Path moreRuntimes = contract("runtimes.yaml", DEV.replace("[claude-code, codex]", "[claude-code, codex, copilot]"), true);
        Path higherCeiling = contract("ceiling.yaml", DEV.replace("ceiling: confidential", "ceiling: restricted"), true);
        Path openNetwork = contract("network.yaml", DEV.replace("network: none", "network: open"), true);
        Path fewer = contract("fewer.yaml", DEV.replace("[claude-code, codex]", "[claude-code]")
                .replace("ceiling: confidential", "ceiling: internal"), true);

        for (Path wider : List.of(moreRuntimes, higherCeiling, openNetwork)) {
            CliTest.Run run = stint("contract", "diff", "--json", before.toString(), wider.toString());
            assertThat(run.json().get("changes")).as(wider.getFileName().toString()).extracting(c -> c.get("kind").asText())
                    .contains("review");
            assertThat(run.exit()).isEqualTo(1);
        }
        CliTest.Run narrower = stint("contract", "diff", "--json", before.toString(), fewer.toString());
        assertThat(narrower.json().get("changes")).extracting(c -> c.get("kind").asText()).doesNotContain("review");
    }

    @Test
    void the_harness_is_part_of_the_hash() throws IOException {
        Path a = contract("a.yaml", DEV, true);
        Path b = contract("b.yaml", DEV.replace("models.dev", "models.other"), true);

        assertThat(stint("contract", "hash", b.toString()).out()).isNotEqualTo(stint("contract", "hash", a.toString()).out());
    }

    @Test
    void a_malformed_harness_is_refused_with_its_line() throws IOException {
        for (String bad : List.of("runtimes: codex", "network: maybe", "ceiling: secret", "colour: red")) {
            String agent = DEV.replace("network: none", bad.startsWith("network") ? bad : "network: none")
                    .replace("runtimes: [claude-code, codex]", bad.startsWith("runtimes") ? bad : "runtimes: [codex]")
                    .replace("ceiling: confidential", bad.startsWith("ceiling") ? bad : "ceiling: confidential")
                    + (bad.startsWith("colour") ? "" : "");
            if (bad.startsWith("colour")) {
                agent = agent.replace("model: models.dev", "model: models.dev\n    " + bad);
            }
            CliTest.Run run = stint("contract", "verify", contract("bad.yaml", agent, true).toString(), SEND, ARCHIVE);

            assertThat(run.exit()).as(bad).isEqualTo(1);
            assertThat(run.err() + run.out()).as(bad).contains("harness");
        }
    }
}
