package io.stintflow.cli;

import static io.stintflow.cli.CliTest.stint;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** SDD 4.5: the tools of a participant, declared in the contract and checked by verify, diff and hash. */
class ToolsContractTest {

    private static final String SEND = "../examples/stint-example-send-report/src/main/resources/stint/workflows";
    private static final String ARCHIVE = "../examples/stint-example-archive-report/src/main/resources/stint/workflows";

    @TempDir
    Path dir;

    private Path contract(String name, String participants, String scopes) throws IOException {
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
                %s
                """.formatted(participants.indent(2).stripTrailing(), scopes));
    }

    private static final String DEV = """
            - id: dev
              kind: agent
              tools:
                inline: [read, 'write(docs/adr/**)', {mcp: knowledge-recall}]
                tasks: [publish-adr]
            """;

    private CliTest.Run verify(Path file) {
        return stint("contract", "verify", "--json", file.toString(), SEND, ARCHIVE);
    }

    private static java.util.List<String> rules(CliTest.Run run) {
        return run.json().get("diagnostics").findValuesAsText("rule");
    }

    /** RF1, RF2 */
    @Test
    void a_participant_declares_inline_tools_and_tasks_and_the_scope_of_each_task() throws IOException {
        Path file = contract("c.yaml", DEV, "scopes:\n  publish-adr: {space: ARCHITECTURE}\n");

        CliTest.Run run = verify(file);

        assertThat(rules(run)).as(run.out() + run.err()).doesNotContain("tool-unknown", "scope-without-task",
                "inline-tool-outside-agent");
        assertThat(stint("contract", "hash", file.toString()).exit()).isZero();
    }

    /** RF1: a vocabulary the four CLIs can map; anything else is refused at parse time of the lint. */
    @Test
    void an_unknown_tool_is_an_error() throws IOException {
        Path file = contract("c.yaml", """
                - id: dev
                  kind: agent
                  tools: {inline: [read, teleport]}
                """, "");

        CliTest.Run run = verify(file);

        assertThat(run.json().get("diagnostics")).extracting(d -> d.get("rule").asText() + " " + d.get("severity").asText())
                .contains("tool-unknown error");
        assertThat(run.exit()).isEqualTo(1);
    }

    /** RF2: a task is a step of the engine, never an inline tool; only an agent or a resident has inline tools. */
    @Test
    void inline_tools_belong_to_agents_and_a_scope_belongs_to_a_declared_task() throws IOException {
        Path file = contract("c.yaml", """
                - id: archive:other
                  kind: workflow
                  tools: {inline: [read]}
                """, "scopes:\n  nobody-declares-me: {space: X}\n");

        assertThat(rules(verify(file))).contains("inline-tool-outside-agent", "scope-without-task");
    }

    /** RF4, CA2: tools wider than what the participant produces. */
    @Test
    void tools_wider_than_what_the_participant_produces_are_reported() throws IOException {
        Path file = contract("c.yaml", """
                - id: dev
                  kind: agent
                  tools: {inline: ['write(**)', 'shell(rm)', 'url(*)']}
                """, "");

        CliTest.Run run = verify(file);

        assertThat(run.json().get("diagnostics")).extracting(d -> d.get("rule").asText() + " " + d.get("severity").asText())
                .contains("tools-wider-than-produces warning");
    }

    /** RF4, CA2: an inline tool with an external effect suggests a task. */
    @Test
    void an_inline_tool_with_an_external_effect_suggests_a_task() throws IOException {
        Path file = contract("c.yaml", """
                - id: dev
                  kind: agent
                  tools: {inline: ['shell(git push)', 'shell(mvn test)']}
                """, "");

        CliTest.Run run = verify(file);

        assertThat(run.json().get("diagnostics")).filteredOn(d -> d.get("rule").asText().equals("inline-tool-external-effect"))
                .singleElement().satisfies(d -> {
                    assertThat(d.get("message").asText()).contains("git push");
                    assertThat(d.get("fixHint").asText()).contains("tasks");
                });
    }

    /** RF2, CA2: a task with an effect declared as a task raises nothing. */
    @Test
    void the_same_effect_as_a_task_is_clean() throws IOException {
        Path file = contract("c.yaml", """
                - id: dev
                  kind: agent
                  tools: {inline: ['shell(mvn test)'], tasks: ['git-push']}
                """, "scopes:\n  git-push: {remote: origin}\n");

        assertThat(rules(verify(file))).doesNotContain("inline-tool-external-effect");
    }

    /** RF5 of the review: widening a participant's tools or a scope asks for review; narrowing does not. */
    @Test
    void diff_asks_for_review_when_the_tools_or_a_scope_widen() throws IOException {
        Path before = contract("before.yaml", DEV, "scopes:\n  publish-adr: {space: ARCHITECTURE}\n");
        Path moreTools = contract("more.yaml", DEV.replace("[read,", "[read, 'shell(mvn)',"),
                "scopes:\n  publish-adr: {space: ARCHITECTURE}\n");
        Path otherScope = contract("scope.yaml", DEV, "scopes:\n  publish-adr: {space: HR}\n");
        Path fewerTools = contract("fewer.yaml", DEV.replace("'write(docs/adr/**)', ", ""),
                "scopes:\n  publish-adr: {space: ARCHITECTURE}\n");

        CliTest.Run wider = stint("contract", "diff", "--json", before.toString(), moreTools.toString());
        CliTest.Run scoped = stint("contract", "diff", "--json", before.toString(), otherScope.toString());
        CliTest.Run narrower = stint("contract", "diff", "--json", before.toString(), fewerTools.toString());

        assertThat(wider.json().get("changes")).extracting(c -> c.get("kind").asText()).contains("review");
        assertThat(scoped.json().get("changes")).extracting(c -> c.get("kind").asText()).contains("review");
        assertThat(narrower.json().get("changes")).extracting(c -> c.get("kind").asText()).doesNotContain("review");
        assertThat(wider.exit()).isEqualTo(1);
        assertThat(narrower.exit()).isZero();
    }

    @Test
    void the_tools_and_the_scopes_are_part_of_the_hash() throws IOException {
        Path a = contract("a.yaml", DEV, "scopes:\n  publish-adr: {space: ARCHITECTURE}\n");
        Path b = contract("b.yaml", DEV, "scopes:\n  publish-adr: {space: HR}\n");
        Path c = contract("c.yaml", DEV.replace("read, ", ""), "scopes:\n  publish-adr: {space: ARCHITECTURE}\n");

        String hash = stint("contract", "hash", a.toString()).out();

        assertThat(stint("contract", "hash", b.toString()).out()).isNotEqualTo(hash);
        assertThat(stint("contract", "hash", c.toString()).out()).isNotEqualTo(hash);
    }

    @Test
    void a_malformed_tools_block_is_refused_with_its_line() throws IOException {
        Path file = contract("c.yaml", """
                - id: dev
                  kind: agent
                  tools: {inline: read}
                """, "");

        CliTest.Run run = stint("contract", "verify", file.toString(), SEND, ARCHIVE);

        assertThat(run.exit()).isEqualTo(1);
        assertThat(run.err() + run.out()).contains("tools");
    }
}
