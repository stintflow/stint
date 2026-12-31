package io.stintflow.cli;

import static io.stintflow.cli.CliTest.stint;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.StringReader;
import java.io.StringWriter;
import java.io.BufferedReader;
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.stintflow.cli.command.McpCommand;

/** SDD 4.3: the same checks for an agent, over MCP on stdio, and the files that teach the agent to use them. */
class McpTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String CORPUS = "src/test/resources/corpus/";
    private static final String SEND = "../examples/stint-example-send-report/src/main/resources/stint/workflows";
    private static final String ARCHIVE = "../examples/stint-example-archive-report/src/main/resources/stint/workflows";

    /** Sends the requests, one JSON per line, and returns the answers in order. */
    private static List<JsonNode> talk(String... requests) throws IOException {
        StringWriter out = new StringWriter();
        PrintWriter writer = new PrintWriter(out);
        McpCommand.server().serve(new BufferedReader(new StringReader(String.join("\n", requests) + "\n")), writer);
        writer.flush();
        List<JsonNode> answers = new ArrayList<>();
        for (String line : out.toString().split("\n")) {
            if (!line.isBlank()) {
                answers.add(JSON.readTree(line));
            }
        }
        return answers;
    }

    private static String call(int id, String tool, String arguments) {
        return "{\"jsonrpc\":\"2.0\",\"id\":" + id + ",\"method\":\"tools/call\",\"params\":{\"name\":\"" + tool
                + "\",\"arguments\":" + arguments + "}}";
    }

    private static final String INITIALIZE = "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":"
            + "{\"protocolVersion\":\"2025-06-18\",\"capabilities\":{},\"clientInfo\":{\"name\":\"test\",\"version\":\"1\"}}}";

    /** CA1 */
    @Test
    void the_handshake_announces_the_tools_and_nothing_else() throws IOException {
        List<JsonNode> answers = talk(INITIALIZE, "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}");

        assertThat(answers).hasSize(1);
        JsonNode result = answers.get(0).get("result");
        assertThat(answers.get(0).get("id").asInt()).isEqualTo(1);
        assertThat(result.get("protocolVersion").asText()).isNotEmpty();
        assertThat(result.at("/serverInfo/name").asText()).isEqualTo("stint");
        assertThat(result.get("capabilities").has("tools")).isTrue();
        assertThat(result.get("capabilities").has("resources")).isFalse();
    }

    /** RF1, RF3 */
    @Test
    void every_tool_is_listed_and_every_one_is_read_only() throws IOException {
        List<JsonNode> answers = talk(INITIALIZE, "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/list\"}");

        JsonNode tools = answers.get(1).at("/result/tools");
        assertThat(tools).extracting(t -> t.get("name").asText()).containsExactlyInAnyOrder("lint", "contract_extract",
                "contract_verify", "contract_diff", "graph", "simulate", "contract_test");
        tools.forEach(tool -> {
            assertThat(tool.at("/annotations/readOnlyHint").asBoolean()).as(tool.get("name").asText()).isTrue();
            assertThat(tool.at("/inputSchema/type").asText()).isEqualTo("object");
            assertThat(tool.get("description").asText()).isNotBlank();
            // nothing here writes: no tool takes a place to write to
            assertThat(tool.at("/inputSchema/properties").has("out")).isFalse();
        });
    }

    /** CA1: what the tool returns is what the CLI prints with --json. */
    @Test
    void a_tool_returns_exactly_what_the_cli_prints() throws IOException {
        String path = CORPUS + "listen-without-producer";

        List<JsonNode> answers = talk(INITIALIZE, call(2, "lint", "{\"paths\":[\"" + path + "\"]}"));

        JsonNode result = answers.get(1).get("result");
        assertThat(result.at("/content/0/type").asText()).isEqualTo("text");
        assertThat(result.at("/content/0/text").asText()).isEqualTo(stint("lint", "--json", path).out());
        // a finding is an answer, not a failure of the tool
        assertThat(result.path("isError").asBoolean(false)).isFalse();
    }

    @Test
    void the_other_tools_answer_like_their_commands() throws IOException {
        String dir = CORPUS + "clean";

        List<JsonNode> answers = talk(INITIALIZE,
                call(2, "graph", "{\"paths\":[\"" + dir + "\"],\"format\":\"mermaid\"}"),
                call(3, "contract_extract", "{\"paths\":[\"" + dir + "\"],\"domain\":\"corpus\"}"),
                call(4, "simulate", "{\"paths\":[\"" + SEND + "\",\"" + ARCHIVE + "\"],\"start\":\"reports:send-report\","
                        + "\"input\":\"src/test/resources/simulate/report-input.json\","
                        + "\"fixtures\":\"src/test/resources/simulate/fixtures.json\"}"));

        assertThat(answers.get(1).at("/result/content/0/text").asText())
                .isEqualTo(stint("graph", "--format", "mermaid", dir).out());
        assertThat(answers.get(2).at("/result/content/0/text").asText())
                .isEqualTo(stint("contract", "extract", "--json", "--domain", "corpus", dir).out());
        JsonNode timeline = JSON.readTree(answers.get(3).at("/result/content/0/text").asText());
        assertThat(timeline.get("ok").asBoolean()).isTrue();
    }

    @Test
    void a_bad_call_is_an_error_the_agent_can_read() throws IOException {
        List<JsonNode> answers = talk(INITIALIZE, call(2, "lint", "{}"), call(3, "lint", "{\"paths\":[\"nowhere\"]}"));

        for (JsonNode answer : answers.subList(1, 3)) {
            assertThat(answer.at("/result/isError").asBoolean()).isTrue();
            assertThat(answer.at("/result/content/0/text").asText()).isNotBlank();
        }
    }

    @Test
    void protocol_mistakes_get_json_rpc_errors() throws IOException {
        List<JsonNode> answers = talk(INITIALIZE, "{not json", "{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"nothing/here\"}",
                call(4, "delete_everything", "{}"), "{\"jsonrpc\":\"2.0\",\"id\":5,\"method\":\"ping\"}");

        assertThat(answers.get(1).at("/error/code").asInt()).isEqualTo(-32700);
        assertThat(answers.get(2).at("/error/code").asInt()).isEqualTo(-32601);
        assertThat(answers.get(3).at("/error/code").asInt()).isEqualTo(-32602);
        assertThat(answers.get(4).has("result")).isTrue();
    }

    /** RF2 */
    @Test
    void the_diagnostics_carry_a_hint_on_how_to_fix_them() {
        CliTest.Run run = stint("lint", "--json", CORPUS + "listen-without-producer", CORPUS + "emit-without-consumer");

        JsonNode diagnostics = run.json().get("diagnostics");
        assertThat(diagnostics).isNotEmpty();
        diagnostics.forEach(d -> assertThat(d.get("fixHint").asText()).as(d.get("rule").asText()).isNotBlank());
    }

    /** CA2 */
    @Test
    void init_writes_the_agent_files_and_says_the_cycle(@TempDir Path dir) throws IOException {
        CliTest.Run run = stint("init", "--agents", dir.toString());

        assertThat(run.exit()).as(run.out() + run.err()).isZero();
        String agents = Files.readString(dir.resolve("AGENTS.md"));
        Path skill = dir.resolve(".claude/skills/stint-choreography/SKILL.md");
        assertThat(skill).exists();
        for (String text : List.of(agents, Files.readString(skill))) {
            assertThat(text).contains("stint lint").contains("contract verify").contains("contract test")
                    .contains("simulate").contains("stint mcp");
            assertThat(text.toLowerCase()).contains("failing test");
        }
        assertThat(Files.readString(skill)).startsWith("---").contains("name: stint-choreography");
    }

    @Test
    void init_never_overwrites_what_is_there(@TempDir Path dir) throws IOException {
        Files.writeString(dir.resolve("AGENTS.md"), "mine");

        CliTest.Run refused = stint("init", "--agents", dir.toString());
        CliTest.Run forced = stint("init", "--agents", "--force", dir.toString());

        assertThat(refused.exit()).isEqualTo(1);
        assertThat(refused.err() + refused.out()).contains("AGENTS.md");
        assertThat(forced.exit()).isZero();
        assertThat(Files.readString(dir.resolve("AGENTS.md"))).isNotEqualTo("mine");
    }
}
