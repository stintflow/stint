package io.stintflow.cli;

import static io.stintflow.cli.CliTest.stint;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpServer;

import io.stintflow.a2a.CardGenerator;

/** SDD 4.8, RF1, RF7, RF8, CA6: the resident participant in the contract, and its Agent Card checked by verify. */
class ResidentContractTest {

    private static final String SEND = "../examples/stint-example-send-report/src/main/resources/stint/workflows";
    private static final String ARCHIVE = "../examples/stint-example-archive-report/src/main/resources/stint/workflows";

    @TempDir
    Path dir;

    private Path contract(String name, String resident) throws IOException {
        Files.writeString(dir.resolve("triage.json"), "{\"type\":\"object\"}");
        return Files.writeString(dir.resolve(name), """
                choreography: 1
                domain: reports
                version: 1.0.0
                publishes:
                  - type: io.stintflow.reports.report-sent.v1
                    producedBy: ['reports:send-report']
                  - type: io.stintflow.reports.conflict-triaged.v1
                    schema: triage.json
                    producedBy: [ops-claw]
                consumes:
                  - type: io.stintflow.reports.report-sent.v1
                participants:
                  - {id: 'reports:send-report', kind: workflow}
                  - {id: 'archive:archive-report', kind: workflow}
                %s
                """.formatted(resident.indent(2).stripTrailing()));
    }

    private static String resident(String card) {
        return """
                - id: ops-claw
                  kind: resident
                  protocol: a2a
                  card: %s
                  skill: triage-conflict
                  consumes: io.stintflow.reports.report-sent.v1
                  produces: {type: io.stintflow.reports.conflict-triaged.v1, schema: triage.json}
                  activation: resident
                  ceiling: internal
                """.formatted(card);
    }

    private static final String RESIDENT = resident("https://claw.internal/.well-known/agent-card.json");

    private CliTest.Run verify(Path file, String... extra) {
        List<String> args = new java.util.ArrayList<>(List.of("contract", "verify", "--json", file.toString(), SEND, ARCHIVE));
        args.addAll(1 + 1, List.of(extra));
        return stint(args.toArray(String[]::new));
    }

    private static List<String> rules(CliTest.Run run) {
        return run.json().get("diagnostics").findValuesAsText("rule");
    }

    @Test
    void a_resident_with_card_skill_produces_and_ceiling_is_clean_and_hashed() throws IOException {
        Path file = contract("c.yaml", RESIDENT);

        CliTest.Run run = verify(file);

        assertThat(rules(run)).as(run.out() + run.err()).doesNotContain("invalid-contract", "resident-produces-undeclared",
                "resident-consumes-undeclared", "resident-without-ceiling", "resident-block-outside-resident",
                "unemitted-type", "wrong-producer");
        String hash = stint("contract", "hash", file.toString()).out();
        assertThat(stint("contract", "hash", contract("o.yaml", RESIDENT.replace("triage-conflict", "other")).toString()).out())
                .isNotEqualTo(hash);
    }

    @Test
    void a_resident_missing_what_it_needs_or_with_another_protocol_is_refused() throws IOException {
        for (String bad : List.of(RESIDENT.replace("protocol: a2a", "protocol: grpc"), RESIDENT.replace("  skill: triage-conflict\n", ""),
                RESIDENT.replace("  card: https://claw.internal/.well-known/agent-card.json\n", ""),
                RESIDENT.replace(", schema: triage.json", ""), RESIDENT.replace("ceiling: internal", "ceiling: secret"))) {
            CliTest.Run run = stint("contract", "verify", contract("bad.yaml", bad).toString(), SEND, ARCHIVE);

            assertThat(run.exit()).as(bad).isEqualTo(1);
            assertThat(run.err() + run.out()).as(bad).containsIgnoringCase("resident");
        }
    }

    @Test
    void the_produced_type_must_be_published_and_the_consumed_one_declared() throws IOException {
        Path produced = contract("p.yaml", RESIDENT.replace("conflict-triaged.v1, schema", "unlisted.v1, schema"));
        Path consumed = contract("c.yaml", RESIDENT.replace("consumes: io.stintflow.reports.report-sent.v1",
                "consumes: io.stintflow.reports.unlisted.v1"));

        assertThat(rules(verify(produced))).contains("resident-produces-undeclared");
        assertThat(rules(verify(consumed))).contains("resident-consumes-undeclared");
    }

    @Test
    void the_resident_keys_on_a_workflow_are_an_error() throws IOException {
        Path file = contract("c.yaml", RESIDENT + "\n- {id: w, kind: workflow, protocol: a2a, card: https://x/y, skill: s, "
                + "produces: {type: io.stintflow.reports.conflict-triaged.v1, schema: triage.json}}\n");

        assertThat(rules(verify(file))).contains("resident-block-outside-resident");
    }

    @Test
    void a_resident_without_a_ceiling_is_warned() throws IOException {
        Path file = contract("c.yaml", RESIDENT.replace("  ceiling: internal\n", ""));

        assertThat(rules(verify(file))).contains("resident-without-ceiling");
    }

    @Test
    void diff_asks_for_review_when_the_resident_changes_where_it_is_or_what_it_may_take() throws IOException {
        Path before = contract("before.yaml", RESIDENT);
        Path otherCard = contract("card.yaml", RESIDENT.replace("claw.internal", "claw.elsewhere"));
        Path otherSkill = contract("skill.yaml", RESIDENT.replace("triage-conflict", "other"));
        Path higher = contract("ceiling.yaml", RESIDENT.replace("ceiling: internal", "ceiling: restricted"));
        Path lower = contract("lower.yaml", RESIDENT.replace("ceiling: internal", "ceiling: internal"));

        for (Path changed : List.of(otherCard, otherSkill, higher)) {
            CliTest.Run run = stint("contract", "diff", "--json", before.toString(), changed.toString());
            assertThat(run.json().get("changes")).as(changed.getFileName().toString()).extracting(c -> c.get("kind").asText())
                    .contains("review");
        }
        assertThat(stint("contract", "diff", "--json", before.toString(), lower.toString()).json().get("changes")).isEmpty();
    }

    // --- RF7, CA6: the card is fetched and checked on request ---

    private HttpServer cardServer(ObjectNode card) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/card", exchange -> {
            byte[] body = card.toString().getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
        return server;
    }

    private static String url(HttpServer server) {
        return "http://127.0.0.1:" + server.getAddress().getPort() + "/card";
    }

    @Test
    void a_good_card_passes_the_check() throws IOException {
        HttpServer server = cardServer(CardGenerator.generate("ops-claw", URI.create("http://x/a2a"), List.of("triage-conflict"), true));
        try {
            CliTest.Run run = verify(contract("c.yaml", resident(url(server))), "--check-cards");

            assertThat(rules(run)).as(run.out() + run.err()).doesNotContain("card-protocol-unsupported", "card-skill-missing",
                    "card-unreachable", "card-unsigned");
        } finally {
            server.stop(0);
        }
    }

    /** CA6 */
    @Test
    void a_card_with_an_unsupported_protocol_or_without_a_required_signature_is_refused() throws IOException {
        ObjectNode old = CardGenerator.generate("ops-claw", URI.create("http://x/a2a"), List.of("triage-conflict"), true);
        old.put("protocolVersion", "0.3.0");
        HttpServer oldServer = cardServer(old);
        HttpServer unsigned = cardServer(CardGenerator.generate("ops-claw", URI.create("http://x/a2a"), List.of("triage-conflict"), true));
        try {
            assertThat(rules(verify(contract("a.yaml", resident(url(oldServer))), "--check-cards")))
                    .contains("card-protocol-unsupported");
            assertThat(rules(verify(contract("b.yaml", resident(url(unsigned))), "--check-cards"))).doesNotContain("card-unsigned");
            assertThat(rules(verify(contract("c.yaml", resident(url(unsigned))), "--check-cards", "--require-signed-cards")))
                    .contains("card-unsigned");
        } finally {
            oldServer.stop(0);
            unsigned.stop(0);
        }
    }

    @Test
    void a_card_that_cannot_be_fetched_is_an_error_only_when_the_check_is_asked() throws IOException {
        Path file = contract("c.yaml", resident("http://127.0.0.1:1/card"));

        assertThat(rules(verify(file))).doesNotContain("card-unreachable");
        assertThat(rules(verify(file, "--check-cards"))).contains("card-unreachable");
    }
}
