package io.stintflow.worker.agent;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.fasterxml.jackson.databind.JsonNode;

import io.stintflow.spi.Sensitivity;
import io.stintflow.wire.Json;

/** SDD 4.9, RF1–RF3, RF8, RF9: the harness serves the subagent, in the same workspace, inside its scope, budget and call limit. */
class SubagentBrokerTest {

    private static final JsonNode NOTE = Json.read("{\"type\":\"object\",\"required\":[\"note\"]}".getBytes(StandardCharsets.UTF_8));

    @TempDir
    Path work;

    List<AgentRun> runs = new ArrayList<>();
    List<AgentInvocation> invocations = new ArrayList<>();

    @BeforeEach
    void clear() {
        runs.clear();
        invocations.clear();
    }

    private static AgentOutput note(String text, long tokens) {
        return new AgentOutput(Json.read(("{\"note\":\"" + text + "\"}").getBytes(StandardCharsets.UTF_8)), "t", tokens, 0);
    }

    private AgentRuntime runtime(Function<AgentInvocation, AgentOutput> action) {
        return new AgentRuntime() {
            @Override
            public String name() {
                return "openai-compatible";
            }

            @Override
            public Capabilities capabilities() {
                return new Capabilities(false, false, false, false);
            }

            @Override
            public AgentOutput run(AgentInvocation invocation) {
                invocations.add(invocation);
                return action.apply(invocation);
            }
        };
    }

    private SubagentSpec helper(List<String> tools, long budget, int maxCalls) {
        return new SubagentSpec("helper", "mechanical", "openai-compatible", "models.helper", tools, budget, maxCalls, NOTE,
                Sensitivity.INTERNAL);
    }

    private SubagentBroker broker(SubagentSpec spec, AgentRuntime runtime, List<String> parentTools) {
        RuntimePolicy policy = LevelRuntimePolicy.of(java.util.Map.of(Sensitivity.INTERNAL,
                java.util.Map.of("openai-compatible", "m-local")));
        return new SubagentBroker("dev", List.of(spec), parentTools, List.of(runtime), policy, Sensitivity.INTERNAL, work,
                Duration.ofMinutes(1), runs::add, "chain-1");
    }

    /** CA1, RF9: the call runs through the harness and leaves a span nested under the parent, with the count of calls. */
    @Test
    void a_call_runs_the_subagent_and_is_recorded_under_the_parent() {
        SubagentBroker broker = broker(helper(List.of("read"), 400, 6), runtime(inv -> note("ok", 30)),
                List.of("read", "write(src/**)"));

        JsonNode result = broker.call("helper", Json.obj().put("question", "q"));

        assertThat(result.path("note").asText()).isEqualTo("ok");
        assertThat(broker.calls("helper")).isEqualTo(1);
        assertThat(runs).hasSize(1);
        assertThat(runs.get(0).parent()).isEqualTo("dev");
        assertThat(runs.get(0).task()).isEqualTo("helper");
        assertThat(runs.get(0).chainId()).isEqualTo("chain-1");
        assertThat(runs.get(0).outcome()).isEqualTo("ok");
        assertThat(runs.get(0).inputTokens()).isEqualTo(30);
        assertThat(invocations.get(0).workdir()).as("the same workspace as the parent").isEqualTo(work);
        assertThat(invocations.get(0).model()).isEqualTo("m-local");
    }

    /** CA3: past maxCalls the call is cut and the parent gets a structured error, not an exception. */
    @Test
    void past_the_calls_limit_the_parent_gets_a_structured_error() {
        AgentRuntime runtime = runtime(inv -> note("ok", 1));
        SubagentBroker broker = broker(helper(List.of("read"), 400, 2), runtime, List.of("read"));

        broker.call("helper", Json.obj());
        broker.call("helper", Json.obj());
        JsonNode third = broker.call("helper", Json.obj());

        assertThat(third.path("error").path("type").asText()).isEqualTo("calls-exceeded");
        assertThat(third.path("error").path("subagent").asText()).isEqualTo("helper");
        assertThat(third.path("error").path("maxCalls").asInt()).isEqualTo(2);
        assertThat(invocations).hasSize(2);
        assertThat(runs).extracting(AgentRun::outcome).containsExactly("ok", "ok", "refused");
    }

    @Test
    void past_the_budget_slice_the_parent_gets_a_structured_error() {
        SubagentBroker broker = broker(helper(List.of("read"), 50, 6), runtime(inv -> note("ok", 60)), List.of("read"));

        JsonNode first = broker.call("helper", Json.obj());
        JsonNode second = broker.call("helper", Json.obj());

        assertThat(first.has("error")).as("the call that crosses the limit still answers").isFalse();
        assertThat(second.path("error").path("type").asText()).isEqualTo("budget-exceeded");
        assertThat(invocations).hasSize(1);
    }

    @Test
    void an_unknown_subagent_is_a_structured_error() {
        SubagentBroker broker = broker(helper(List.of("read"), 400, 6), runtime(inv -> note("ok", 1)), List.of("read"));

        assertThat(broker.call("ghost", Json.obj()).path("error").path("type").asText()).isEqualTo("unknown-subagent");
    }

    /** RF2: the write scope of the subagent is its own, narrower than the parent's. */
    @Test
    void a_subagent_that_writes_outside_its_scope_is_cut() throws IOException {
        SubagentBroker readOnly = broker(helper(List.of("read"), 400, 6), runtime(inv -> {
            write(inv.workdir().resolve("src/A.java"));
            return note("ok", 1);
        }), List.of("read", "write(src/**)"));
        SubagentBroker scoped = broker(helper(List.of("read", "write(src/gen/**)"), 400, 6), runtime(inv -> {
            write(inv.workdir().resolve("src/gen/B.java"));
            return note("ok", 1);
        }), List.of("read", "write(src/**)"));

        JsonNode refused = readOnly.call("helper", Json.obj());
        JsonNode allowed = scoped.call("helper", Json.obj());

        assertThat(refused.path("error").path("type").asText()).isEqualTo("scope-violation");
        assertThat(refused.path("error").path("files").get(0).asText()).isEqualTo("src/A.java");
        assertThat(allowed.has("error")).isFalse();
    }

    @Test
    void what_the_parent_already_wrote_is_not_blamed_on_the_subagent() throws IOException {
        write(work.resolve("src/ParentWork.java"));
        SubagentBroker broker = broker(helper(List.of("read"), 400, 6), runtime(inv -> note("ok", 1)),
                List.of("read", "write(src/**)"));

        assertThat(broker.call("helper", Json.obj()).has("error")).isFalse();
    }

    @Test
    void an_answer_outside_the_schema_of_the_subagent_is_a_structured_error_without_the_value() {
        SubagentBroker broker = broker(helper(List.of("read"), 400, 6), runtime(inv -> new AgentOutput(
                Json.read("{\"wrong\":\"SECRET\"}".getBytes(StandardCharsets.UTF_8)), "t", 1, 0)), List.of("read"));

        JsonNode result = broker.call("helper", Json.obj());

        assertThat(result.path("error").path("type").asText()).isEqualTo("invalid-output");
        assertThat(result.toString()).doesNotContain("SECRET");
    }

    /** CA2 in the harness: a tool outside the parent's is refused when the broker is built, not trusted to the lint alone. */
    @Test
    void a_subagent_with_a_tool_outside_the_parent_cannot_be_served() {
        assertThatThrownBy(() -> broker(helper(List.of("read", "shell(rm)"), 400, 6), runtime(inv -> note("ok", 1)),
                List.of("read"))).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("shell(rm)");
    }

    @Test
    void a_ceiling_below_the_level_of_the_data_refuses_the_call() {
        SubagentSpec internalOnly = helper(List.of("read"), 400, 6);
        SubagentBroker broker = new SubagentBroker("dev", List.of(internalOnly), List.of("read"),
                List.of(runtime(inv -> note("ok", 1))), LevelRuntimePolicy.of(java.util.Map.of(Sensitivity.CONFIDENTIAL,
                        java.util.Map.of("openai-compatible", "m"))), Sensitivity.CONFIDENTIAL, work, Duration.ofMinutes(1),
                runs::add, "chain-1");

        assertThat(broker.call("helper", Json.obj()).path("error").path("type").asText()).isEqualTo("level-above-ceiling");
        assertThat(invocations).isEmpty();
    }

    /** RF2: the parent sees the subagent as the tool subagent:<id>, served over MCP by the harness. */
    @Test
    void the_subagents_are_listed_and_called_as_mcp_tools() {
        SubagentBroker broker = broker(helper(List.of("read"), 400, 6), runtime(inv -> note("ok", 1)), List.of("read"));
        SubagentMcp mcp = new SubagentMcp(broker);

        JsonNode list = mcp.handle(Json.read("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/list\"}".getBytes(StandardCharsets.UTF_8)));
        JsonNode call = mcp.handle(Json.read(("{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\",\"params\":"
                + "{\"name\":\"subagent:helper\",\"arguments\":{\"question\":\"q\"}}}").getBytes(StandardCharsets.UTF_8)));
        JsonNode over = mcp.handle(Json.read(("{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/call\",\"params\":"
                + "{\"name\":\"subagent:ghost\",\"arguments\":{}}}").getBytes(StandardCharsets.UTF_8)));
        JsonNode init = mcp.handle(Json.read("{\"jsonrpc\":\"2.0\",\"id\":0,\"method\":\"initialize\"}".getBytes(StandardCharsets.UTF_8)));
        JsonNode note = mcp.handle(Json.read("{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}".getBytes(StandardCharsets.UTF_8)));

        assertThat(list.path("result").path("tools").get(0).path("name").asText()).isEqualTo("subagent:helper");
        assertThat(call.path("result").path("isError").asBoolean()).isFalse();
        assertThat(call.path("result").path("content").get(0).path("text").asText()).contains("ok");
        assertThat(over.path("result").path("isError").asBoolean()).isTrue();
        assertThat(init.path("result").path("capabilities").has("tools")).isTrue();
        assertThat(note).as("a notification gets no answer").isNull();
    }

    private static void write(Path file) {
        try {
            Files.createDirectories(file.getParent());
            Files.writeString(file, "x");
        } catch (IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
    }
}
