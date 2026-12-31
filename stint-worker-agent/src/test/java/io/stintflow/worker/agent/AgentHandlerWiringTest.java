package io.stintflow.worker.agent;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.fasterxml.jackson.databind.JsonNode;

import io.stintflow.spi.ErrorInfo;
import io.stintflow.spi.Lineage;
import io.stintflow.spi.Sensitivity;
import io.stintflow.spi.WorkflowRef;
import io.stintflow.wire.Json;
import io.stintflow.worker.TaskContext;
import io.stintflow.worker.TaskFailure;

/** SDD 4.9, wiring: the handler hands the subagents to the runtime and consults the escalation gate before giving up a task. */
class AgentHandlerWiringTest {

    private static final String SECRET = "SECRET-MEETING-CONTENT";
    private static final JsonNode SCHEMA = Json.read("{\"type\":\"object\",\"required\":[\"title\"],\"properties\":{\"title\":{\"type\":\"string\"}}}".getBytes(StandardCharsets.UTF_8));
    private static final JsonNode NOTE = Json.read("{\"type\":\"object\",\"required\":[\"note\"]}".getBytes(StandardCharsets.UTF_8));

    @TempDir
    Path dir;

    AgentHandlerTest.Blobs blobs = new AgentHandlerTest.Blobs();
    List<AgentRun> runs = new ArrayList<>();
    RuntimePolicy policy = LevelRuntimePolicy.of(Map.of(Sensitivity.INTERNAL,
            Map.of("scripted", "model-a", "sub", "model-sub")));

    private static AgentOutput out(String json) {
        return new AgentOutput(Json.read(json.getBytes(StandardCharsets.UTF_8)), "t", 1, 1);
    }

    private AgentSpec spec(List<SubagentSpec> subagents, int maxAttempts) {
        return new AgentSpec("dev", List.of("scripted"), "Do it.", SCHEMA, List.of("read", "write(src/**)"), List.of(),
                Duration.ofMinutes(1), Sensitivity.INTERNAL, Network.NONE, subagents, maxAttempts);
    }

    private SubagentSpec helper(List<String> tools) {
        return new SubagentSpec("helper", "mechanical", "sub", "models.helper", tools, 400, 3, NOTE, Sensitivity.INTERNAL);
    }

    private AgentHandlerTest.Scripted sub() {
        return new AgentHandlerTest.Scripted("sub", inv -> out("{\"note\":\"from helper\"}"));
    }

    private TaskContext ctx(int attempt) {
        return new TaskContext("dev", "i-1", "c-" + attempt, attempt, Json.obj().put("meeting", SECRET),
                new WorkflowRef("ns", "wf", "1.0.0"), "chain-1", Lineage.NONE, null, Sensitivity.INTERNAL, null);
    }

    private ErrorInfo failure(AgentHandler handler, TaskContext ctx) {
        try {
            handler.execute(ctx).toCompletableFuture().join();
        } catch (CompletionException e) {
            return ((TaskFailure) e.getCause()).toErrorInfo();
        }
        throw new AssertionError("a failure was expected");
    }

    @Test
    void the_runtime_gets_the_subagents_as_mcp_tools_and_a_call_runs_under_the_parent() {
        List<String> answers = new ArrayList<>();
        AgentHandlerTest.Scripted parent = new AgentHandlerTest.Scripted("scripted", inv -> {
            JsonNode listed = inv.subagents().handle(Json.read(
                    "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/list\"}".getBytes(StandardCharsets.UTF_8)));
            answers.add(listed.path("result").path("tools").get(0).path("name").asText());
            JsonNode called = inv.subagents().handle(Json.read(("{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\","
                    + "\"params\":{\"name\":\"subagent:helper\",\"arguments\":{}}}").getBytes(StandardCharsets.UTF_8)));
            answers.add(called.path("result").path("content").get(0).path("text").asText());
            return out("{\"title\":\"done\"}");
        });
        AgentHandler handler = new AgentHandler(spec(List.of(helper(List.of("read"))), 1), List.of(parent, sub()), policy,
                blobs, runs::add, dir.resolve("work"));

        JsonNode result = handler.execute(ctx(1)).toCompletableFuture().join();

        assertThat(result.path("title").asText()).isEqualTo("done");
        assertThat(answers.get(0)).isEqualTo("subagent:helper");
        assertThat(answers.get(1)).contains("from helper");
        assertThat(runs).extracting(AgentRun::task).containsExactly("helper", "dev");
        assertThat(runs.get(0).parent()).isEqualTo("dev");
        assertThat(runs.get(1).parent()).isNull();
    }

    @Test
    void without_subagents_the_runtime_gets_none() {
        List<Object> seen = new ArrayList<>();
        AgentHandlerTest.Scripted parent = new AgentHandlerTest.Scripted("scripted", inv -> {
            seen.add(inv.subagents());
            return out("{\"title\":\"done\"}");
        });

        new AgentHandler(spec(List.of(), 1), List.of(parent), policy, blobs, runs::add, dir.resolve("work")).execute(ctx(1))
                .toCompletableFuture().join();

        assertThat(seen).containsExactly((Object) null);
    }

    @Test
    void a_subagent_with_a_tool_the_parent_lacks_is_a_configuration_error_before_any_run() {
        AgentHandlerTest.Scripted parent = new AgentHandlerTest.Scripted("scripted", inv -> out("{\"title\":\"x\"}"));
        AgentHandler handler = new AgentHandler(spec(List.of(helper(List.of("read", "shell(rm)"))), 1), List.of(parent, sub()),
                policy, blobs, runs::add, dir.resolve("work"));

        ErrorInfo error = failure(handler, ctx(1));

        assertThat(error.type()).isEqualTo(ErrorInfo.StandardType.CONFIGURATION.uri());
        assertThat(parent.runs).isEmpty();
    }

    private final List<JsonNode> consulted = new ArrayList<>();
    private final List<String> asked = new ArrayList<>();
    private boolean approve = true;

    private EscalationGate gate(String checkpoint) {
        return new EscalationGate(new EscalationGate.Spec("attemptsExhausted", "consultant", 1, checkpoint), history -> {
            consulted.add(history);
            return Json.obj().put("advice", "use the other module");
        }, (id, task) -> {
            asked.add(id);
            return approve;
        }, history -> {
            com.fasterxml.jackson.databind.node.ObjectNode copy = history.deepCopy();
            copy.remove("detail");
            return copy;
        });
    }

    private AgentHandler escalating(AgentHandlerTest.Scripted parent, int maxAttempts, String checkpoint) {
        return new AgentHandler(spec(List.of(), maxAttempts), List.of(parent), policy, blobs, runs::add,
                dir.resolve("work"), gate(checkpoint));
    }

    /** RF5: after the last attempt the consultant is asked, and the task starts again with its guidance in the payload. */
    @Test
    void after_the_last_attempt_the_task_restarts_with_the_guidance_of_the_consultant() {
        List<String> payloads = new ArrayList<>();
        AgentHandlerTest.Scripted parent = new AgentHandlerTest.Scripted("scripted", inv -> {
            try {
                payloads.add(Files.readString(inv.inputFile()));
            } catch (java.io.IOException e) {
                throw new IllegalStateException(e);
            }
            return payloads.size() == 1 ? out("{\"title\":3}") : out("{\"title\":\"fixed\"}");
        });

        JsonNode result = escalating(parent, 1, "approve-consultant").execute(ctx(1)).toCompletableFuture().join();

        assertThat(result.path("title").asText()).isEqualTo("fixed");
        assertThat(payloads.get(0)).doesNotContain("guidance");
        assertThat(payloads.get(1)).contains("use the other module");
        assertThat(asked).containsExactly("approve-consultant");
        assertThat(consulted.get(0).path("task").asText()).isEqualTo("dev");
        assertThat(consulted.get(0).path("failure").asText()).isEqualTo("invalid");
        assertThat(consulted.toString()).doesNotContain(SECRET);
        assertThat(runs.getLast().outcome()).isEqualTo("ok");
    }

    @Test
    void while_attempts_remain_the_failure_goes_back_to_the_engine_and_the_consultant_is_not_asked() {
        AgentHandlerTest.Scripted parent = new AgentHandlerTest.Scripted("scripted", inv -> out("{\"title\":3}"));

        ErrorInfo error = failure(escalating(parent, 3, null), ctx(1));

        assertThat(error.type()).isEqualTo(ErrorInfo.TYPE_VALIDATION);
        assertThat(consulted).isEmpty();
    }

    @Test
    void a_denied_checkpoint_leaves_the_original_failure() {
        AgentHandlerTest.Scripted parent = new AgentHandlerTest.Scripted("scripted", inv -> out("{\"title\":3}"));
        approve = false;

        ErrorInfo error = failure(escalating(parent, 1, "approve-consultant"), ctx(1));

        assertThat(error.type()).isEqualTo(ErrorInfo.TYPE_VALIDATION);
        assertThat(consulted).isEmpty();
        assertThat(parent.runs).hasSize(1);
    }

    @Test
    void a_second_failure_after_the_guidance_is_not_escalated_again() {
        AgentHandlerTest.Scripted parent = new AgentHandlerTest.Scripted("scripted", inv -> out("{\"title\":3}"));

        ErrorInfo error = failure(escalating(parent, 1, null), ctx(1));

        assertThat(error.type()).isEqualTo(ErrorInfo.TYPE_VALIDATION);
        assertThat(parent.runs).hasSize(2);
        assertThat(consulted).hasSize(1);
    }

    @Test
    void a_refusal_is_never_escalated() {
        AgentHandlerTest.Scripted parent = new AgentHandlerTest.Scripted("scripted", inv -> {
            try {
                Files.createDirectories(inv.workdir().resolve("other"));
                Files.writeString(inv.workdir().resolve("other/x.txt"), "x");
            } catch (java.io.IOException e) {
                throw new IllegalStateException(e);
            }
            return out("{\"title\":\"x\"}");
        });

        ErrorInfo error = failure(escalating(parent, 1, null), ctx(1));

        assertThat(error.type()).isEqualTo(ErrorInfo.StandardType.AUTHORIZATION.uri());
        assertThat(consulted).isEmpty();
    }
}
