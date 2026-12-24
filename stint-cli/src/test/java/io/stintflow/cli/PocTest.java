package io.stintflow.cli;

import static io.stintflow.cli.CliTest.stint;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpServer;

import io.stintflow.cli.poc.Poc;

/**
 * SDD S.19, the Stint side of the PoC, run three ways: through the API ({@link Poc}), the CLI ({@code stint poc run}) and
 * the UI ({@code stint ui --poc}, which shows the same timeline). The remote agent is a scripted A2A server on loopback:
 * the human decides on its side, as they do in Telegram.
 */
class PocTest {

    private static final String SEND = "../examples/stint-example-send-report/src/main/resources/stint/workflows";
    private static final String ARCHIVE = "../examples/stint-example-archive-report/src/main/resources/stint/workflows";
    private static final ObjectMapper JSON = new ObjectMapper();

    @TempDir
    Path dir;

    /** A resident that asks for a human decision on its side, then answers with {@code finalState}. */
    private static final class Remote implements AutoCloseable {
        final HttpServer server;
        final List<String> methods = new CopyOnWriteArrayList<>();
        final List<String> authorizations = new CopyOnWriteArrayList<>();
        final AtomicInteger gets = new AtomicInteger();

        Remote(String finalState) throws IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/card", ex -> reply(ex, "{\"url\":\"" + rpc() + "\"}"));
            server.createContext("/rpc", ex -> {
                JsonNode request = JSON.readTree(ex.getRequestBody().readAllBytes());
                String method = request.path("method").asText();
                methods.add(method);
                authorizations.add(String.valueOf(ex.getRequestHeaders().getFirst("Authorization")));
                String task = switch (method) {
                    case "SendMessage" -> task("input-required", "");
                    case "GetTask" -> gets.incrementAndGet() < 3 ? task("input-required", "")
                            : task(finalState, ",\"artifacts\":[{\"parts\":[{\"kind\":\"data\",\"data\":{\"messageId\":\"tg-42\"}}]}]");
                    default -> task("canceled", "");
                };
                reply(ex, "{\"jsonrpc\":\"2.0\",\"id\":" + request.path("id") + ",\"result\":" + task + "}");
            });
            server.start();
        }

        private static String task(String state, String extra) {
            return "{\"id\":\"t-1\",\"kind\":\"task\",\"status\":{\"state\":\"" + state + "\"}" + extra + "}";
        }

        private static void reply(com.sun.net.httpserver.HttpExchange ex, String body) throws IOException {
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().add("Content-Type", "application/json");
            ex.sendResponseHeaders(200, bytes.length);
            ex.getResponseBody().write(bytes);
            ex.close();
        }

        String rpc() {
            return "http://127.0.0.1:" + server.getAddress().getPort() + "/rpc";
        }

        String card() {
            return "http://127.0.0.1:" + server.getAddress().getPort() + "/card";
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }

    /** The contract that declares the resident, a scenario that binds its skill to a task of send-report, and the fixtures of the rest. */
    private Path scenario(Remote remote, String tokenEnv) throws IOException {
        Files.writeString(dir.resolve("answer.json"), "{\"type\":\"object\",\"required\":[\"messageId\"]}");
        Files.writeString(dir.resolve("contract.yaml"), """
                choreography: 1
                domain: reports
                version: 1.0.0
                publishes:
                  - type: io.stintflow.reports.report-sent.v1
                    producedBy: ['reports:send-report']
                  - type: io.stintflow.reports.email-sent.v1
                    schema: answer.json
                    producedBy: [ops-claw]
                consumes:
                  - type: io.stintflow.reports.report-sent.v1
                participants:
                  - {id: 'reports:send-report', kind: workflow}
                  - {id: 'archive:archive-report', kind: workflow}
                  - id: ops-claw
                    kind: resident
                    protocol: a2a
                    card: %s
                    skill: review
                    consumes: io.stintflow.reports.report-sent.v1
                    produces: {type: io.stintflow.reports.email-sent.v1, schema: answer.json}
                    activation: resident
                    ceiling: internal
                    humanPoints:
                      - {id: delivery, on: delivery, timeout: PT30S, onTimeout: deny}
                """.formatted(remote.card()));
        Files.writeString(dir.resolve("fixtures.json"), "{\"tasks\":{\"archive-record\":{\"output\":{\"archived\":true}}}}");
        return Files.writeString(dir.resolve("poc.yaml"), """
                workflows: ['%s', '%s']
                contract: contract.yaml
                start: reports:send-report
                input: {recipient: ops@example.com, subject: Weekly report, body: All green.}
                fixtures: fixtures.json
                residents:
                  ops-claw: {task: send-email%s}
                deadline: PT20S
                """.formatted(Path.of(SEND).toAbsolutePath().toString().replace('\\', '/'),
                Path.of(ARCHIVE).toAbsolutePath().toString().replace('\\', '/'),
                tokenEnv == null ? "" : ", tokenEnv: " + tokenEnv));
    }

    private static JsonNode step(JsonNode timeline, String kind, String name) {
        for (JsonNode step : timeline.path("steps")) {
            if (step.path("kind").asText().equals(kind) && step.path("name").asText().equals(name)) {
                return step;
            }
        }
        throw new AssertionError("no " + kind + " " + name + " in " + timeline);
    }

    /** CA3, through the API. */
    @Test
    void the_chain_waits_for_the_human_on_the_remote_side_and_goes_on_with_their_answer() throws Exception {
        try (Remote remote = new Remote("completed")) {
            ObjectNode timeline = Poc.run(Poc.Scenario.load(scenario(remote, "PEER_TOKEN"), Map.of("PEER_TOKEN", "peer-secret")::get));

            assertThat(timeline.path("ok").asBoolean()).as(timeline.toString()).isTrue();
            assertThat(step(timeline, "task", "send-email").path("output").path("messageId").asText()).isEqualTo("tg-42");
            assertThat(step(timeline, "instance", "archive:archive-report")).isNotNull();
            assertThat(remote.methods).containsOnlyOnce("SendMessage");
            assertThat(remote.authorizations).allMatch("Bearer peer-secret"::equals);
            assertThat(timeline.path("audit").findValuesAsText("actor")).contains("ops-claw");
            assertThat(timeline.toString()).doesNotContain("peer-secret");
        }
    }

    /** CA2: a human who denies stops the chain, and no one retries for them. */
    @Test
    void a_denied_review_fails_the_chain_without_asking_again() throws Exception {
        try (Remote remote = new Remote("rejected")) {
            ObjectNode timeline = Poc.run(Poc.Scenario.load(scenario(remote, null), k -> null));

            assertThat(timeline.path("ok").asBoolean()).isFalse();
            assertThat(step(timeline, "task", "send-email").path("status").asText()).isEqualTo("FAILED");
            assertThat(remote.methods).containsOnlyOnce("SendMessage");
        }
    }

    /** RF8: a token that is not in the environment is a mistake to say, not a call without authentication. */
    @Test
    void a_token_missing_from_the_environment_is_refused_before_anything_is_sent() throws Exception {
        try (Remote remote = new Remote("completed")) {
            Path file = scenario(remote, "PEER_TOKEN");

            assertThatThrownBy(() -> Poc.Scenario.load(file, k -> null)).hasMessageContaining("PEER_TOKEN");
            assertThat(remote.methods).isEmpty();
        }
    }

    @Test
    void a_task_bound_to_a_resident_the_contract_does_not_declare_is_refused() throws Exception {
        try (Remote remote = new Remote("completed")) {
            Path file = scenario(remote, null);
            Files.writeString(file, Files.readString(file).replace("ops-claw: {task", "nobody: {task"));

            assertThatThrownBy(() -> Poc.Scenario.load(file, k -> null)).hasMessageContaining("nobody");
        }
    }

    /** The CLI way. */
    @Test
    void stint_poc_run_prints_the_same_timeline() throws Exception {
        try (Remote remote = new Remote("completed")) {
            CliTest.Run run = stint("poc", "run", "--json", scenario(remote, null).toString());

            assertThat(run.exit()).as(run.out()).isZero();
            assertThat(run.json().path("ok").asBoolean()).isTrue();
            assertThat(step(run.json(), "task", "send-email").path("status").asText()).isEqualTo("COMPLETED");
        }
    }

    @Test
    void stint_poc_run_exits_1_when_the_human_denies() throws Exception {
        try (Remote remote = new Remote("rejected")) {
            assertThat(stint("poc", "run", scenario(remote, null).toString()).exit()).isEqualTo(1);
        }
    }

    @Test
    void a_scenario_that_does_not_exist_is_a_usage_error() {
        assertThat(stint("poc", "run", dir.resolve("nope.yaml").toString()).exit()).isEqualTo(2);
    }
}
