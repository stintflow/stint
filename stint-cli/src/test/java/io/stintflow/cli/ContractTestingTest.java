package io.stintflow.cli;

import static io.stintflow.cli.CliTest.stint;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.fasterxml.jackson.databind.JsonNode;

/** SDD 4.10: the tests a contract declares, run by the CLI over the in-memory chain. */
class ContractTestingTest {

    private static final String SEND = "../examples/stint-example-send-report/src/main/resources/stint/workflows";
    private static final String ARCHIVE = "../examples/stint-example-archive-report/src/main/resources/stint/workflows";
    private static final String SIM = "src/test/resources/simulate/";

    private static final String SCHEMA = """
            {"type":"object","required":["recipient","messageId"],
             "properties":{"recipient":{"type":"string"},"messageId":{"type":"string"},"subject":{"type":"string"}}}
            """;

    @TempDir
    Path dir;

    @BeforeEach
    void files() throws IOException {
        Files.createDirectories(dir.resolve("schemas"));
        Files.writeString(dir.resolve("schemas/report-sent.json"), SCHEMA);
        Files.copy(Path.of(SIM + "fixtures.json"), dir.resolve("fixtures.json"));
        Files.copy(Path.of(SIM + "report-sent.json"), dir.resolve("report-sent.json"));
        Files.writeString(dir.resolve("start-send.json"), """
                {"start": "reports:send-report",
                 "input": {"recipient": "ops@example.com", "subject": "Weekly report", "body": "All green."}}
                """);
    }

    private Path contract(String participants, String tests) throws IOException {
        return Files.writeString(dir.resolve("choreography.yaml"), """
                choreography: 1
                domain: reports
                version: 1.0.0
                publishes:
                  - type: io.stintflow.reports.report-sent.v1
                    schema: schemas/report-sent.json
                    producedBy: ['reports:send-report']
                consumes:
                  - type: io.stintflow.reports.report-sent.v1
                    schema: schemas/report-sent.json
                participants:
                %s
                tests:
                  fixtures: fixtures.json
                %s
                """.formatted(participants.indent(2).stripTrailing(), tests.indent(2).stripTrailing()));
    }

    private static final String WORKFLOWS = """
            - {id: 'reports:send-report', kind: workflow}
            - {id: 'archive:archive-report', kind: workflow}
            """;

    private CliTest.Run test(Path contract, String... extra) {
        List<String> args = new ArrayList<>(List.of("contract", "test", "--json", contract.toString(), SEND, ARCHIVE));
        args.addAll(List.of(extra));
        return stint(args.toArray(String[]::new));
    }

    /** CA1 */
    @Test
    void examples_and_chains_run_over_the_simulation() throws IOException {
        Path file = contract(WORKFLOWS, """
                examples:
                  - participant: 'reports:send-report'
                    given: start-send.json
                    expect:
                      schema: true
                      jq: ['.messageId == "msg-1"', '.recipient | length > 0']
                  - participant: 'archive:archive-report'
                    given: report-sent.json
                    expect: {jq: ['.archived == true']}
                chains:
                  - given: start-send.json
                    expect: ['io.stintflow.reports.report-sent.v1']
                    within: PT30S
                """);

        CliTest.Run run = test(file);

        assertThat(run.exit()).as(run.out() + run.err()).isZero();
        assertThat(run.json().get("results")).extracting(r -> r.get("kind").asText() + " " + r.get("status").asText())
                .containsExactly("example passed", "example passed", "chain passed");
    }

    /** CA1: a fixture that does not match fails with a diagnostic that says what and where. */
    @Test
    void a_wrong_expectation_fails_and_says_which() throws IOException {
        Path file = contract(WORKFLOWS, """
                examples:
                  - participant: 'reports:send-report'
                    given: start-send.json
                    expect: {jq: ['.messageId == "msg-2"']}
                chains:
                  - given: start-send.json
                    expect: ['io.stintflow.reports.report-archived.v1']
                """);

        CliTest.Run run = test(file);

        assertThat(run.exit()).isEqualTo(1);
        JsonNode results = run.json().get("results");
        assertThat(results).extracting(r -> r.get("status").asText()).containsExactly("failed", "failed");
        assertThat(results.get(0).get("message").asText()).contains(".messageId == \"msg-2\"");
        assertThat(results.get(1).get("message").asText()).contains("io.stintflow.reports.report-archived.v1");
    }

    @Test
    void an_output_that_breaks_the_schema_fails_the_example() throws IOException {
        Files.writeString(dir.resolve("schemas/report-sent.json"),
                SCHEMA.replace("\"messageId\":{\"type\":\"string\"}", "\"messageId\":{\"type\":\"integer\"}"));
        Path file = contract(WORKFLOWS, """
                examples:
                  - participant: 'reports:send-report'
                    given: start-send.json
                    expect: {schema: true}
                """);

        CliTest.Run run = test(file);

        assertThat(run.exit()).isEqualTo(1);
        assertThat(run.json().get("results").get(0).get("message").asText()).contains("messageId");
    }

    /** RF2 */
    @Test
    void the_filters_pick_a_participant_and_a_kind() throws IOException {
        Path file = contract(WORKFLOWS, """
                examples:
                  - participant: 'reports:send-report'
                    given: start-send.json
                    expect: {schema: true}
                  - participant: 'archive:archive-report'
                    given: report-sent.json
                    expect: {jq: ['.archived == true']}
                chains:
                  - given: start-send.json
                    expect: ['io.stintflow.reports.report-sent.v1']
                """);

        assertThat(test(file, "--participant", "archive:archive-report").json().get("results")).hasSize(1);
        assertThat(test(file, "--type", "chains").json().get("results")).hasSize(1);
    }

    /** RF1: the acceptance tests are the harness's, not the CLI's. */
    @Test
    void acceptance_tests_are_listed_and_left_to_the_harness() throws IOException {
        Path file = contract(WORKFLOWS + "- {id: dev, kind: agent}\n", """
                acceptance:
                  - participant: dev
                    tdd: required
                    run: mvn -q -pl ${module} test
                """);

        CliTest.Run run = test(file, "--type", "acceptance");

        assertThat(run.exit()).as(run.out() + run.err()).isZero();
        assertThat(run.json().get("results").get(0).get("status").asText()).isEqualTo("skipped");
    }

    /** CA2 (RF3) */
    @Test
    void verify_lints_the_tests() throws IOException {
        Path file = contract(WORKFLOWS + "- {id: dev, kind: agent}\n", """
                examples:
                  - participant: 'reports:send-report'
                    given: start-send.json
                    expect: {jq: ['.nothing.here == 1']}
                """);

        CliTest.Run run = stint("contract", "verify", "--json", file.toString(), SEND, ARCHIVE);

        assertThat(run.json().get("diagnostics")).extracting(d -> d.get("rule").asText() + " " + d.get("severity").asText())
                .contains("participant-without-example warning", "agent-without-tests error",
                        "assertion-outside-schema error");
        assertThat(run.exit()).isEqualTo(1);
    }

    @Test
    void strict_makes_a_participant_without_an_example_an_error() throws IOException {
        Path file = contract(WORKFLOWS, """
                examples:
                  - participant: 'reports:send-report'
                    given: start-send.json
                    expect: {schema: true}
                """);

        assertThat(stint("contract", "verify", file.toString(), SEND, ARCHIVE).exit()).isZero();
        assertThat(stint("contract", "verify", "--strict", file.toString(), SEND, ARCHIVE).exit()).isEqualTo(1);
    }

    /** CA5 and RF6 */
    @Test
    void diff_asks_for_review_when_a_test_goes_away_or_loosens() throws IOException {
        String example = """
                examples:
                  - participant: 'reports:send-report'
                    given: start-send.json
                    expect: {schema: true, jq: ['.messageId == "msg-1"']}
                """;
        Path before = contract(WORKFLOWS, example);
        Files.copy(before, dir.resolve("before.yaml"));
        Path removed = contract(WORKFLOWS, "examples: []\n");
        Files.copy(removed, dir.resolve("removed.yaml"));
        Path loosened = contract(WORKFLOWS, example.replace(", jq: ['.messageId == \"msg-1\"']", ""));

        CliTest.Run gone = stint("diff".equals("") ? "" : "contract", "diff", "--json", dir.resolve("before.yaml").toString(),
                dir.resolve("removed.yaml").toString());
        CliTest.Run looser = stint("contract", "diff", "--json", dir.resolve("before.yaml").toString(), loosened.toString());

        assertThat(gone.json().get("changes")).extracting(c -> c.get("kind").asText()).contains("review");
        assertThat(looser.json().get("changes")).extracting(c -> c.get("kind").asText()).contains("review");
        assertThat(gone.exit()).isEqualTo(1);
        assertThat(stint("contract", "diff", "--reviewed", dir.resolve("before.yaml").toString(),
                dir.resolve("removed.yaml").toString()).exit()).isZero();
    }

    /** RF6 */
    @Test
    void the_tests_are_part_of_the_hash() throws IOException {
        Path a = contract(WORKFLOWS, "examples: []\n");
        String hash = stint("contract", "hash", a.toString()).out();
        Path b = contract(WORKFLOWS, """
                examples:
                  - participant: 'reports:send-report'
                    given: start-send.json
                    expect: {schema: true}
                """);

        assertThat(stint("contract", "hash", b.toString()).out()).isNotEqualTo(hash);
    }
}
