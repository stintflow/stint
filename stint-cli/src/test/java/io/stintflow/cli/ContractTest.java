package io.stintflow.cli;

import static io.stintflow.cli.CliTest.stint;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;

/** SDD 4.2, sec. 6: the choreography contract, through the command line. */
class ContractTest {

    private static final String WORKFLOWS = "../examples/stint-example-product-meeting/src/main/resources/stint/workflows";
    private static final String SCENARIO = "../examples/stint-example-product-meeting/contracts/choreography.yaml";
    private static final String SCHEMA = """
            {"type":"object","required":["id"],"properties":{
              "id":{"type":"string"},"note":{"type":"string"},"status":{"type":"string","enum":["open","done"]}}}
            """;

    @TempDir
    Path dir;

    /** Writes a contract that publishes or consumes one fact with {@code schema}. */
    private Path contract(String name, String version, String side, String type, String schema) throws IOException {
        Path home = Files.createDirectories(dir.resolve(name).resolve("schemas"));
        Files.writeString(home.resolve("fact.json"), schema);
        String other = side.equals("publishes") ? "consumes" : "publishes";
        return Files.writeString(home.resolveSibling("choreography.yaml"), """
                choreography: 1
                domain: corpus
                version: %s
                %s:
                  - type: %s
                    schema: schemas/fact.json
                %s: []
                participants: []
                """.formatted(version, side, type, other));
    }

    /** CA1 */
    @Test
    void the_contract_of_the_scenario_verifies_without_errors() {
        CliTest.Run run = stint("contract", "verify", "--json", SCENARIO, WORKFLOWS);

        assertThat(run.json().get("errors").asInt()).as(run.out() + run.err()).isZero();
        assertThat(run.exit()).isZero();
    }

    /** CA1: the contract of the scenario is the extracted one, not a hand-written cousin. */
    @Test
    void the_contract_of_the_scenario_publishes_what_extraction_finds() throws IOException {
        CliTest.Run run = stint("contract", "extract", WORKFLOWS, "--external", "io.stintflow.*");
        JsonNode extracted = new YAMLMapper().readTree(run.out());
        JsonNode committed = new YAMLMapper().readTree(Path.of(SCENARIO).toFile());

        assertThat(committed.get("publishes")).extracting(e -> e.get("type").asText())
                .containsExactlyElementsOf(types(extracted.get("publishes")));
        assertThat(committed.get("consumes")).extracting(e -> e.get("type").asText())
                .containsExactlyElementsOf(types(extracted.get("consumes")));
    }

    private static List<String> types(JsonNode entries) {
        List<String> types = new ArrayList<>();
        entries.forEach(e -> types.add(e.get("type").asText()));
        return types;
    }

    /** RF3 */
    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "unpublished-type   | publishes: []",
            "unemitted-type     | publishes: [{type: io.corpus.sent.v1}, {type: io.corpus.never.v1}]",
            "undeclared-consume | consumes: []",
    })
    void verify_reports_where_contract_and_definitions_differ(String rule, String override) throws IOException {
        String publishes = override.startsWith("publishes") ? override : "publishes: [{type: io.corpus.sent.v1}]";
        String consumes = override.startsWith("consumes") ? override : "consumes: [{type: io.corpus.sent.v1}]";
        Path file = Files.writeString(dir.resolve("choreography.yaml"),
                "choreography: 1\ndomain: corpus\nversion: 1.0.0\n" + publishes + "\n" + consumes + "\n"
                        + "participants: [{id: 'corpus:sender', kind: workflow}, {id: 'corpus:receiver', kind: workflow}]\n");

        CliTest.Run run = stint("contract", "verify", "--json", file.toString(), "src/test/resources/corpus/clean");

        assertThat(run.json().get("diagnostics")).extracting(d -> d.get("rule").asText()).contains(rule);
        assertThat(run.exit()).isEqualTo(1);
    }

    /** RF3 */
    @Test
    void verify_refuses_a_correlation_outside_the_schema() throws IOException {
        Files.writeString(dir.resolve("fact.json"), "{\"type\":\"object\",\"properties\":{\"other\":{\"type\":\"string\"}}}");
        Path file = Files.writeString(dir.resolve("choreography.yaml"), """
                choreography: 1
                domain: corpus
                version: 1.0.0
                publishes: []
                consumes: [{type: io.corpus.never-sent.v1, from: elsewhere, schema: fact.json}]
                participants: [{id: 'corpus:waiter', kind: workflow}]
                """);

        CliTest.Run run = stint("contract", "verify", "--json", file.toString(),
                "src/test/resources/corpus/listen-without-producer");

        // SDD 4.10 added a warning for a participant without an example; this contract declares no tests
        assertThat(run.json().get("diagnostics")).extracting(d -> d.get("rule").asText())
                .filteredOn(rule -> !rule.equals("participant-without-example"))
                .containsExactly("correlation-outside-schema");
    }

    /** CA2: a change is breaking or not according to which side of the fact the domain is on. */
    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "publishes | removed-field   | breaking",
            "publishes | new-required    | compatible",
            "publishes | widened-enum    | breaking",
            "publishes | new-optional    | compatible",
            "publishes | changed-type    | breaking",
            "consumes  | removed-field   | compatible",
            "consumes  | new-required    | breaking",
            "consumes  | widened-enum    | compatible",
            "consumes  | changed-type    | breaking",
    })
    void diff_classifies_schema_changes(String side, String change, String kind) throws IOException {
        String next = switch (change) {
            case "removed-field" -> SCHEMA.replace("\"note\":{\"type\":\"string\"},", "");
            case "new-required" -> SCHEMA.replace("[\"id\"]", "[\"id\",\"note\"]");
            case "widened-enum" -> SCHEMA.replace("\"done\"", "\"done\",\"late\"");
            case "new-optional" -> SCHEMA.replace("\"note\":", "\"extra\":{\"type\":\"string\"},\"note\":");
            default -> SCHEMA.replace("\"id\":{\"type\":\"string\"}", "\"id\":{\"type\":\"integer\"}");
        };
        Path a = contract("a", "1.0.0", side, "io.corpus.fact.v1", SCHEMA);
        Path b = contract("b", "1.1.0", side, "io.corpus.fact.v1", next);

        CliTest.Run run = stint("contract", "diff", "--json", a.toString(), b.toString());

        assertThat(run.json().get("changes")).as(run.out() + run.err()).isNotEmpty()
                .allSatisfy(c -> assertThat(c.get("kind").asText()).isEqualTo(kind));
        assertThat(run.exit()).isEqualTo(kind.equals("breaking") ? 1 : 0);
    }

    /** RF4 */
    @Test
    void a_breaking_change_with_a_new_major_passes_and_a_new_type_is_compatible() throws IOException {
        Path a = contract("a", "1.0.0", "publishes", "io.corpus.fact.v1", SCHEMA);
        Path major = contract("b", "2.0.0", "publishes", "io.corpus.other.v1", SCHEMA);

        CliTest.Run run = stint("contract", "diff", "--json", a.toString(), major.toString());

        assertThat(run.json().get("changes")).extracting(c -> c.get("kind").asText())
                .containsExactlyInAnyOrder("breaking", "compatible");
        assertThat(run.exit()).isZero();
    }

    /** CA3: fail closed. */
    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "choreography: 2",
            "version: one",
            "surprise: true",
            "publishes: [{type: io.stintflow.task.x.v1}]",
            "publishes: [{type: io.corpus.a.v1, schema: missing.json}]",
            "publishes: [{type: io.corpus.a.v1, schema: ../outside.json}]",
            "publishes: [{type: io.corpus.a.v1}, {type: io.corpus.a.v1}]",
            "checkpoints: [{id: plan}]",
            "checkpoints: [{id: plan, timeout: PT1H, onTimeout: wait}]",
    })
    void an_invalid_contract_does_not_load(String line) throws IOException {
        List<String> lines = new ArrayList<>(List.of("choreography: 1", "domain: corpus", "version: 1.0.0",
                "publishes: []", "consumes: []", "participants: []"));
        lines.removeIf(l -> l.startsWith(line.substring(0, line.indexOf(':') + 1)));
        lines.add(line);
        Files.writeString(dir.resolve("outside.json"), "{}");
        Path home = Files.createDirectories(dir.resolve("home"));
        Path file = Files.writeString(home.resolve("choreography.yaml"), String.join("\n", lines) + "\n");

        CliTest.Run run = stint("contract", "verify", file.toString(), "src/test/resources/corpus/clean");

        assertThat(run.exit()).as(run.out() + run.err()).isEqualTo(1);
        assertThat(run.out()).contains("[invalid-contract]");
    }

    /** RF6 */
    @Test
    void the_hash_follows_the_content_and_not_the_layout() throws IOException {
        Path a = contract("a", "1.0.0", "publishes", "io.corpus.fact.v1", SCHEMA);
        Path same = contract("b", "1.0.0", "publishes", "io.corpus.fact.v1", SCHEMA.replace("\n", " "));
        Path other = contract("c", "1.0.0", "publishes", "io.corpus.fact.v1", SCHEMA.replace("done", "closed"));

        String hash = stint("contract", "hash", a.toString()).out().trim();

        assertThat(hash).matches("[0-9a-f]{64}");
        assertThat(stint("contract", "hash", same.toString()).out().trim()).isEqualTo(hash);
        assertThat(stint("contract", "hash", other.toString()).out().trim()).isNotEqualTo(hash);
    }

    /** RF5. CA4 (validation by an AsyncAPI parser) is not covered here: see docs/sdd/4.2.md. */
    @Test
    void export_writes_an_asyncapi_3_document() throws IOException {
        Path file = contract("a", "1.0.0", "publishes", "io.corpus.fact.v1", SCHEMA);

        CliTest.Run run = stint("export", "asyncapi", file.toString());

        JsonNode document = new YAMLMapper().readTree(run.out());
        assertThat(run.exit()).as(run.err()).isZero();
        assertThat(document.get("asyncapi").asText()).isEqualTo("3.0.0");
        assertThat(document.at("/info/version").asText()).isEqualTo("1.0.0");
        assertThat(document.at("/channels/io.corpus.fact.v1/address").asText()).isEqualTo("io.corpus.fact.v1");
        assertThat(document.at("/operations/send.io.corpus.fact.v1/action").asText()).isEqualTo("send");
        assertThat(document.at("/operations/send.io.corpus.fact.v1/channel/$ref").asText())
                .isEqualTo("#/channels/io.corpus.fact.v1");
        assertThat(document.at("/components/messages/io.corpus.fact.v1/payload/required/0").asText()).isEqualTo("id");
    }
}
