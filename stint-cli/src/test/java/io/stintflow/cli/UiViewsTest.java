package io.stintflow.cli;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.stintflow.cli.ui.UiServer;

/** SDD 4.4, the screens of the prototype: overview, contract with its participants, diff and exports — all GET, all read only. */
class UiViewsTest {

    private static final String SEND = "../examples/stint-example-send-report/src/main/resources/stint/workflows";
    private static final String ARCHIVE = "../examples/stint-example-archive-report/src/main/resources/stint/workflows";

    private static final String CONTRACT = """
            choreography: 1
            domain: reports
            version: 1.1.0
            publishes:
              - type: io.stintflow.reports.report-sent.v1
                producedBy: ['reports:send-report']
              - type: io.stintflow.reports.draft-ready.v1
                schema: draft.json
                producedBy: [adr-drafter]
              - type: io.stintflow.reports.conflict-triaged.v1
                schema: draft.json
                producedBy: [ops-claw]
            consumes:
              - type: io.stintflow.reports.report-sent.v1
                consumedBy: [adr-drafter, ops-claw]
            participants:
              - {id: 'reports:send-report', kind: workflow}
              - {id: 'archive:archive-report', kind: workflow, activation: warm, budget: 2}
              - id: adr-drafter
                kind: agent
                harness: {runtimes: [claude-code, codex], ceiling: confidential, budget: 200000}
                tools: {inline: ['read', 'write(docs/**)'], tasks: [publish-adr]}
                humanPoints:
                  - {id: plan, on: plan, timeout: PT30M, onTimeout: deny}
              - id: ops-claw
                kind: resident
                protocol: a2a
                card: https://claw.internal/.well-known/agent-card.json
                skill: triage-conflict
                consumes: io.stintflow.reports.report-sent.v1
                produces: {type: io.stintflow.reports.conflict-triaged.v1, schema: draft.json}
                activation: resident
                ceiling: internal
            """;

    private final HttpClient http = HttpClient.newHttpClient();
    private final ObjectMapper mapper = new ObjectMapper();
    private UiServer ui;

    @TempDir
    Path dir;

    private UiServer start(String blobstore, String stint, boolean against) throws IOException {
        Files.writeString(dir.resolve("draft.json"), "{\"type\":\"object\"}");
        Path now = Files.writeString(dir.resolve("now.yaml"), CONTRACT);
        Path before = against ? Files.writeString(dir.resolve("before.yaml"),
                CONTRACT.replace("version: 1.1.0", "version: 1.0.0").replace("runtimes: [claude-code, codex]", "runtimes: [claude-code]"))
                : null;
        ui = UiServer.start(List.of(Path.of(SEND), Path.of(ARCHIVE)), List.of(), now, 0,
                new UiServer.Options(before, blobstore, stint));
        return ui;
    }

    @AfterEach
    void stop() {
        if (ui != null) {
            ui.close();
        }
    }

    private JsonNode get(String path) throws Exception {
        HttpResponse<String> response = http.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + ui.port() + path)).build(), HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as(path).isEqualTo(200);
        return mapper.readTree(response.body());
    }

    private static JsonNode row(JsonNode rows, String id) {
        for (JsonNode row : rows) {
            if (row.path("id").asText(row.path("type").asText()).equals(id)) {
                return row;
            }
        }
        throw new AssertionError(id + " is not in " + rows);
    }

    @Test
    void the_overview_counts_by_kind_and_tells_what_each_participant_consumes_produces_and_how_it_is_up() throws Exception {
        start(null, null, false);

        JsonNode overview = get("/api/overview");

        assertThat(overview.path("counts").path("workflow").asInt()).isEqualTo(2);
        assertThat(overview.path("counts").path("agent").asInt()).isEqualTo(1);
        assertThat(overview.path("counts").path("resident").asInt()).isEqualTo(1);
        JsonNode claw = row(overview.get("participants"), "ops-claw");
        assertThat(claw.path("kind").asText()).isEqualTo("resident");
        assertThat(claw.path("activation").asText()).isEqualTo("resident");
        assertThat(claw.path("consumes")).extracting(JsonNode::asText).containsExactly("io.stintflow.reports.report-sent.v1");
        assertThat(claw.path("produces")).extracting(JsonNode::asText).containsExactly("io.stintflow.reports.conflict-triaged.v1");
        assertThat(row(overview.get("participants"), "archive:archive-report").path("activation").asText()).isEqualTo("warm");
        assertThat(row(overview.get("participants"), "reports:send-report").path("activation").asText()).isEqualTo("lazy");
        assertThat(row(overview.get("participants"), "adr-drafter").path("runtime").asText()).isEqualTo("claude-code, codex");
    }

    @Test
    void the_contract_carries_its_text_and_the_detail_of_each_participant() throws Exception {
        start(null, null, false);

        JsonNode contract = get("/api/contract");

        assertThat(contract.path("text").asText()).startsWith("choreography: 1");
        assertThat(contract.path("hash").asText()).isNotBlank();
        JsonNode agent = row(contract.get("participants"), "adr-drafter");
        assertThat(agent.path("harness").path("runtimes")).extracting(JsonNode::asText).containsExactly("claude-code", "codex");
        assertThat(agent.path("harness").path("ceiling").asText()).isEqualTo("confidential");
        assertThat(agent.path("tools").path("inline")).extracting(JsonNode::asText).contains("write(docs/**)");
        assertThat(agent.path("humanPoints").get(0).path("timeout").asText()).isEqualTo("PT30M");
        JsonNode claw = row(contract.get("participants"), "ops-claw");
        assertThat(claw.path("resident").path("skill").asText()).isEqualTo("triage-conflict");
        assertThat(claw.path("resident").path("card").asText()).endsWith("agent-card.json");
        assertThat(claw.path("resident").path("ceiling").asText()).isEqualTo("internal");
        JsonNode published = row(contract.get("publishes"), "io.stintflow.reports.draft-ready.v1");
        assertThat(published.path("schema").asBoolean()).isTrue();
        assertThat(published.path("producedBy")).extracting(JsonNode::asText).containsExactly("adr-drafter");
    }

    @Test
    void the_diff_against_an_older_contract_lists_the_changes_and_without_one_it_is_null() throws Exception {
        start(null, null, true);

        JsonNode diff = get("/api/diff");

        assertThat(diff.path("from").asText()).isEqualTo("1.0.0");
        assertThat(diff.path("to").asText()).isEqualTo("1.1.0");
        assertThat(diff.path("changes")).extracting(c -> c.path("kind").asText()).contains("review");
        assertThat(diff.path("changes").toString()).contains("codex");
        stop();
        start(null, null, false);
        assertThat(get("/api/diff").isNull()).isTrue();
    }

    @Test
    void the_exports_are_served_and_the_policy_says_what_it_still_needs() throws Exception {
        start(null, null, false);
        assertThat(get("/api/export/asyncapi").path("asyncapi").asText()).startsWith("3.");
        assertThat(get("/api/export/openshell-policy").path("missing")).extracting(JsonNode::asText)
                .containsExactly("--blobstore", "--stint");
        stop();

        start("blobs.internal:443", "stint.internal:8443", false);
        JsonNode policy = get("/api/export/openshell-policy");

        assertThat(policy.path("defaultEgress").asText()).isEqualTo("deny");
        assertThat(policy.path("residents").path("ops-claw").path("egress")).extracting(e -> e.path("host").asText())
                .containsExactlyInAnyOrder("blobs.internal:443", "stint.internal:8443");
    }

    @Test
    void the_new_routes_refuse_anything_but_get() throws Exception {
        start(null, null, false);

        for (String path : List.of("/api/overview", "/api/diff", "/api/export/asyncapi")) {
            HttpResponse<String> response = http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + ui.port() + path))
                    .POST(HttpRequest.BodyPublishers.ofString("x")).build(), HttpResponse.BodyHandlers.ofString());
            assertThat(response.statusCode()).as(path).isEqualTo(405);
        }
    }

    @Test
    void a_contract_that_does_not_load_is_a_422_that_says_why_and_not_a_blank_page() throws Exception {
        Path broken = Files.writeString(dir.resolve("broken.yaml"), "choreography: 1\ndomain: reports\nversion: nope\n");
        ui = UiServer.start(List.of(Path.of(SEND)), List.of(), broken, 0);

        HttpResponse<String> response = http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + ui.port() + "/api/overview")).build(),
                HttpResponse.BodyHandlers.ofString());

        assertThat(response.statusCode()).isEqualTo(422);
        assertThat(mapper.readTree(response.body()).path("error").asText()).contains("version");
    }
}
