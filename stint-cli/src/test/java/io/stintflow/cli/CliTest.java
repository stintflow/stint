package io.stintflow.cli;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;

import io.stintflow.cli.command.StintCommand;

/** SDD 4.1, sec. 6: the acceptance criteria, through the command line. */
class CliTest {

    private static final String CORPUS = "src/test/resources/corpus/";
    private static final String EXAMPLES = "../examples/";

    record Run(int exit, String out, String err) {
        JsonNode json() {
            try {
                return new ObjectMapper().readTree(out);
            } catch (IOException e) {
                throw new AssertionError("not JSON: " + out, e);
            }
        }
    }

    static Run stint(String... args) {
        StringWriter out = new StringWriter();
        StringWriter err = new StringWriter();
        PrintWriter o = new PrintWriter(out);
        PrintWriter e = new PrintWriter(err);
        int exit = StintCommand.execute(o, e, args);
        o.flush();
        e.flush();
        return new Run(exit, out.toString().replace("\r\n", "\n"), err.toString());
    }

    /** CA1 */
    @Test
    void the_example_definitions_lint_without_errors() {
        List<String> args = new ArrayList<>(List.of("lint", "--json",
                EXAMPLES + "stint-example-product-meeting/src/main/resources/stint/workflows",
                EXAMPLES + "stint-example-send-report/src/main/resources/stint/workflows",
                EXAMPLES + "stint-example-archive-report/src/main/resources/stint/workflows"));
        // facts published by code or from outside the repository (SDD 4.1, sec. 8b)
        for (String type : List.of("io.stintflow.examples.meeting-recorded.v1",
                "io.stintflow.examples.question-asked.v1",
                "io.stintflow.examples.architecture-decisions-drafted.v1",
                "io.stintflow.knowledge.erasure-requested.v1",
                "io.stintflow.knowledge.area-erasure-requested.v1",
                "io.stintflow.knowledge.embedding-changed.v1")) {
            args.add("--external");
            args.add(type);
        }
        Run run = stint(args.toArray(String[]::new));

        assertThat(run.json().get("errors").asInt()).as(run.out()).isZero();
        assertThat(run.exit()).isZero();
    }

    /** CA2 */
    @ParameterizedTest
    @CsvSource({
            "load,                    load,                    error,   bad.yaml,      8,  1",
            "emit-without-consumer,   emit-without-consumer,   warning, lonely.yaml,   12, 0",
            "listen-without-producer, listen-without-producer, error,   waiter.yaml,   11, 1",
            "start-without-producer,  start-without-producer,  error,   starter.yaml,  9,  1",
            "reserved-emit,           reserved-type,           error,   faker.yaml,    12, 1",
            "reserved-start,          reserved-type,           error,   snoop.yaml,    9,  1",
            "event-cycle,             event-cycle,             warning, ping.yaml,     16, 0",
            "dynamic-emit-type,       dynamic-emit-type,       warning, dynamic.yaml,  12, 0",
            "duplicate-definition,    duplicate-definition,    error,   two.yaml,      4,  1",
    })
    void each_rule_fires_on_its_line(String directory, String rule, String severity, String file, int line,
            int exit) {
        Run run = stint("lint", "--json", CORPUS + directory);

        List<String> found = new ArrayList<>();
        run.json().get("diagnostics").forEach(d -> found.add(d.get("rule").asText() + " " + d.get("severity").asText()
                + " " + d.get("file").asText() + ":" + d.get("line").asInt()));
        assertThat(found).contains(rule + " " + severity + " " + CORPUS + directory + "/" + file + ":" + line);
        assertThat(run.exit()).as(run.out()).isEqualTo(exit);
    }

    @Test
    void a_clean_choreography_has_no_diagnostics() {
        Run run = stint("lint", "--json", CORPUS + "clean");

        assertThat(run.json().get("diagnostics")).isEmpty();
        assertThat(run.exit()).isZero();
    }

    @Test
    void an_external_prefix_declares_the_producer() {
        Run run = stint("lint", "--external", "io.corpus.*", CORPUS + "start-without-producer");

        assertThat(run.exit()).as(run.out()).isZero();
    }

    /** CA3 */
    @Test
    void the_json_output_is_stable() throws IOException {
        Run run = stint("lint", "--json", CORPUS + "start-without-producer", CORPUS + "emit-without-consumer");

        String golden = Files.readString(Path.of("src/test/resources/golden/lint.json"), StandardCharsets.UTF_8)
                .replace("\r\n", "\n");
        assertThat(run.out()).isEqualTo(golden);
    }

    /** RF3 */
    @Test
    void contract_extract_drafts_the_published_language() throws IOException {
        Run run = stint("contract", "extract", CORPUS + "clean", CORPUS + "start-without-producer",
                "--domain", "corpus", "--external", "io.corpus.outside.v1");

        JsonNode contract = new YAMLMapper().readTree(run.out());
        assertThat(run.exit()).as(run.err()).isZero();
        assertThat(contract.get("choreography").asInt()).isEqualTo(1);
        assertThat(contract.get("domain").asText()).isEqualTo("corpus");
        assertThat(contract.get("version").asText()).isEqualTo("0.1.0");
        assertThat(contract.at("/publishes/0/type").asText()).isEqualTo("io.corpus.sent.v1");
        assertThat(contract.at("/publishes/0/producedBy/0").asText()).isEqualTo("corpus:sender");
        assertThat(contract.at("/consumes/0/type").asText()).isEqualTo("io.corpus.outside.v1");
        assertThat(contract.at("/consumes/0/from").asText()).isEqualTo("external");
        assertThat(contract.at("/consumes/0/consumedBy/0").asText()).isEqualTo("corpus:starter");
        assertThat(contract.get("participants")).extracting(p -> p.get("id").asText() + " " + p.get("kind").asText())
                .containsExactly("corpus:receiver workflow", "corpus:sender workflow", "corpus:starter workflow");
    }

    /** RF4 */
    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "text    | corpus:sender -[produces]-> io.corpus.sent.v1",
            "dot     | \"corpus:sender\" -> \"io.corpus.sent.v1\" [label=\"produces\"];",
            "mermaid | -->|produces|",
    })
    void graph_is_printed_in_each_format(String format, String expected) {
        Run run = stint("graph", "--format", format, CORPUS + "clean");

        assertThat(run.exit()).as(run.err()).isZero();
        assertThat(run.out()).contains(expected);
    }

    @Test
    void graph_in_json_has_nodes_and_edges() {
        Run run = stint("graph", "--json", CORPUS + "clean");

        assertThat(run.json().get("nodes")).extracting(n -> n.get("kind").asText())
                .containsExactlyInAnyOrder("workflow", "workflow", "event");
        assertThat(run.json().get("edges")).extracting(e -> e.get("kind").asText())
                .containsExactlyInAnyOrder("produces", "starts");
    }

    /** RF5 */
    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"lint", "lint no-such-path", "frobnicate"})
    void a_usage_error_exits_2(String line) {
        assertThat(stint(line.split(" ")).exit()).isEqualTo(2);
    }
}
