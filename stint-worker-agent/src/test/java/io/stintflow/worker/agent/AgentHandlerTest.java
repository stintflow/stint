package io.stintflow.worker.agent;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.stintflow.spi.BlobNotFoundException;
import io.stintflow.spi.BlobStore;
import io.stintflow.spi.ErrorInfo;
import io.stintflow.spi.Lineage;
import io.stintflow.spi.Sensitivity;
import io.stintflow.spi.WorkflowRef;
import io.stintflow.wire.Json;
import io.stintflow.worker.TaskContext;
import io.stintflow.worker.TaskFailure;

/** SDD 4.7: the step handler that makes a CLI agent a participant — policy, isolation, validation, traceability. */
class AgentHandlerTest {

    private static final String SECRET = "SECRET-MEETING-CONTENT";

    static final class Blobs implements BlobStore {
        final Map<URI, byte[]> data = new ConcurrentHashMap<>();

        @Override
        public CompletionStage<URI> put(byte[] bytes, String key) {
            URI uri = URI.create("mem://" + key);
            data.put(uri, bytes);
            return CompletableFuture.completedFuture(uri);
        }

        @Override
        public CompletionStage<byte[]> get(URI ref) {
            byte[] bytes = data.get(ref);
            return bytes == null ? CompletableFuture.failedFuture(new BlobNotFoundException(ref, "absent"))
                    : CompletableFuture.completedFuture(bytes);
        }

        @Override
        public CompletionStage<Void> delete(URI ref) {
            data.remove(ref);
            return CompletableFuture.completedFuture(null);
        }
    }

    /** A runtime that does what the test says inside the invocation, instead of calling a CLI. */
    static final class Scripted implements AgentRuntime {
        final String name;
        final Function<AgentInvocation, AgentOutput> action;
        final List<AgentInvocation> runs = new ArrayList<>();

        Scripted(String name, Function<AgentInvocation, AgentOutput> action) {
            this.name = name;
            this.action = action;
        }

        @Override
        public String name() {
            return name;
        }

        @Override
        public Capabilities capabilities() {
            return new Capabilities(true, true, false, false);
        }

        @Override
        public AgentOutput run(AgentInvocation invocation) {
            runs.add(invocation);
            return action.apply(invocation);
        }
    }

    private static final JsonNode SCHEMA = Json.read(("{\"type\":\"object\",\"required\":[\"title\"],"
            + "\"properties\":{\"title\":{\"type\":\"string\"},\"requestedTasks\":{\"type\":\"array\"}}}")
            .getBytes(StandardCharsets.UTF_8));

    @TempDir
    Path dir;

    Blobs blobs = new Blobs();
    List<AgentRun> runs = new ArrayList<>();
    RuntimePolicy policy;

    @BeforeEach
    void policy() {
        policy = LevelRuntimePolicy.of(Map.of(Sensitivity.INTERNAL, Map.of("scripted", "model-a", "claude-code", "m"),
                Sensitivity.CONFIDENTIAL, Map.of("scripted", "model-b"),
                Sensitivity.RESTRICTED, Map.of("local", "model-local")));
    }

    private static AgentOutput answer(String json) {
        return new AgentOutput(Json.read(json.getBytes(StandardCharsets.UTF_8)), "transcript " + SECRET, 7, 3);
    }

    private AgentSpec spec(List<String> inlineTools, List<String> tasks, Sensitivity ceiling) {
        return new AgentSpec("draft-adr", List.of("claude-code", "scripted"), "Draft the ADR.", SCHEMA, inlineTools,
                tasks, Duration.ofMinutes(1), ceiling, Network.NONE);
    }

    private AgentHandler handler(AgentSpec spec, Scripted... runtimes) {
        return new AgentHandler(spec, List.of(runtimes), policy, blobs, runs::add, dir.resolve("work"));
    }

    private TaskContext ctx(JsonNode input, Sensitivity level) {
        return new TaskContext("draft-adr", "i-1", "c-1", 1, input, new WorkflowRef("ns", "wf", "1.0.0"), "chain-1",
                Lineage.NONE, null, level, null);
    }

    private JsonNode input() {
        return Json.obj().put("meeting", SECRET);
    }

    private JsonNode run(AgentHandler handler, TaskContext ctx) {
        return handler.execute(ctx).toCompletableFuture().join();
    }

    private ErrorInfo failure(AgentHandler handler, TaskContext ctx) {
        try {
            handler.execute(ctx).toCompletableFuture().join();
        } catch (CompletionException e) {
            return ((TaskFailure) e.getCause()).toErrorInfo();
        } catch (TaskFailure e) {
            return e.toErrorInfo();
        }
        throw new AssertionError("a failure was expected");
    }

    /** RF5: the payload is a file outside the workspace; RF7: the transcript goes to the blob store. */
    @Test
    void a_valid_answer_becomes_the_result_with_the_payload_as_a_file_and_the_transcript_in_the_blob_store() {
        List<String> seen = new ArrayList<>();
        Scripted agent = new Scripted("scripted", inv -> {
            try {
                seen.add(Files.readString(inv.inputFile()));
                seen.add(String.valueOf(inv.inputFile().startsWith(inv.workdir())));
            } catch (IOException e) {
                throw new IllegalStateException(e);
            }
            return answer("{\"title\":\"Use SQS\"}");
        });

        JsonNode result = run(handler(spec(List.of("read"), List.of(), Sensitivity.INTERNAL), agent),
                ctx(input(), Sensitivity.INTERNAL));

        assertThat(result.path("title").asText()).isEqualTo("Use SQS");
        assertThat(seen.get(0)).contains(SECRET);
        assertThat(seen.get(1)).as("the payload is not inside the workspace").isEqualTo("false");
        assertThat(agent.runs.get(0).instruction()).doesNotContain(SECRET);
        assertThat(blobs.data.values()).anyMatch(bytes -> new String(bytes, StandardCharsets.UTF_8).contains("transcript"));
        assertThat(runs).hasSize(1);
        assertThat(runs.get(0).outcome()).isEqualTo("ok");
        assertThat(runs.get(0).runtime()).isEqualTo("scripted");
        assertThat(runs.get(0).model()).isEqualTo("model-a");
        assertThat(runs.get(0).chainId()).isEqualTo("chain-1");
        assertThat(runs.get(0).inputTokens()).isEqualTo(7);
        assertThat(runs.get(0).transcript()).isNotNull();
    }

    /** CA5: spans and logs carry ids, counts and times, never content. */
    @Test
    void the_telemetry_record_carries_no_content() {
        run(handler(spec(List.of("read"), List.of(), Sensitivity.INTERNAL),
                new Scripted("scripted", inv -> answer("{\"title\":\"x\"}"))), ctx(input(), Sensitivity.INTERNAL));

        assertThat(runs.get(0).toString()).doesNotContain(SECRET);
    }

    @Test
    void the_work_directory_does_not_outlive_the_run() throws IOException {
        run(handler(spec(List.of("read"), List.of(), Sensitivity.INTERNAL),
                new Scripted("scripted", inv -> answer("{\"title\":\"x\"}"))), ctx(input(), Sensitivity.INTERNAL));

        try (var left = Files.exists(dir.resolve("work")) ? Files.list(dir.resolve("work")) : java.util.stream.Stream.<Path>empty()) {
            assertThat(left.toList()).isEmpty();
        }
    }

    /** CA2, RF4: an answer outside the schema never becomes a fact; the error is the standard validation one, without the value. */
    @Test
    void an_answer_outside_the_schema_fails_with_the_validation_error_and_no_content() {
        Scripted agent = new Scripted("scripted", inv -> answer("{\"title\":12}"));

        ErrorInfo error = failure(handler(spec(List.of("read"), List.of(), Sensitivity.INTERNAL), agent),
                ctx(input(), Sensitivity.INTERNAL));

        assertThat(error.type()).isEqualTo(ErrorInfo.TYPE_VALIDATION);
        assertThat(error.detail()).contains("$.title").doesNotContain(SECRET);
        assertThat(runs.get(0).outcome()).isEqualTo("invalid");
    }

    /** RF6: runtime and model come from the policy, by the level of the data, in the order of the contract's preference. */
    @Test
    void the_policy_picks_the_first_preferred_runtime_it_allows_at_the_level() {
        Scripted claude = new Scripted("claude-code", inv -> answer("{\"title\":\"c\"}"));
        Scripted scripted = new Scripted("scripted", inv -> answer("{\"title\":\"s\"}"));

        run(handler(spec(List.of("read"), List.of(), Sensitivity.RESTRICTED), claude, scripted),
                ctx(input(), Sensitivity.CONFIDENTIAL));

        assertThat(claude.runs).as("claude-code is not allowed for confidential data").isEmpty();
        assertThat(scripted.runs.get(0).model()).isEqualTo("model-b");
    }

    @Test
    void no_allowed_runtime_for_the_level_refuses_before_running_anything() {
        Scripted agent = new Scripted("scripted", inv -> answer("{\"title\":\"x\"}"));

        ErrorInfo error = failure(handler(spec(List.of("read"), List.of(), Sensitivity.RESTRICTED), agent),
                ctx(input(), Sensitivity.RESTRICTED));

        assertThat(error.type()).isEqualTo(ErrorInfo.StandardType.AUTHORIZATION.uri());
        assertThat(agent.runs).isEmpty();
        assertThat(runs.get(0).outcome()).isEqualTo("refused");
    }

    @Test
    void a_level_above_the_ceiling_of_the_participant_is_refused() {
        Scripted agent = new Scripted("scripted", inv -> answer("{\"title\":\"x\"}"));

        ErrorInfo error = failure(handler(spec(List.of("read"), List.of(), Sensitivity.INTERNAL), agent),
                ctx(input(), Sensitivity.CONFIDENTIAL));

        assertThat(error.type()).isEqualTo(ErrorInfo.StandardType.AUTHORIZATION.uri());
        assertThat(agent.runs).isEmpty();
    }

    /** SDD 4.5, RF5: the policy of tools by level is applied here, where the agent starts. */
    @Test
    void a_tool_the_level_does_not_allow_is_refused_before_the_run() {
        Scripted agent = new Scripted("scripted", inv -> answer("{\"title\":\"x\"}"));

        ErrorInfo error = failure(handler(spec(List.of("read", "url(https://x.org/**)"), List.of(), Sensitivity.RESTRICTED),
                agent), ctx(input(), Sensitivity.CONFIDENTIAL));

        assertThat(error.type()).isEqualTo(ErrorInfo.StandardType.AUTHORIZATION.uri());
        assertThat(error.detail()).contains("url");
        assertThat(agent.runs).isEmpty();
    }

    /** CA3: a write outside write(glob) is refused by the harness, whatever the CLI allowed. */
    @Test
    void a_write_outside_the_scope_fails_even_though_the_agent_did_it() {
        Scripted agent = new Scripted("scripted", inv -> {
            write(inv.workdir().resolve("docs/adr/0001.md"), "ok");
            write(inv.workdir().resolve("src/Evil.java"), "x");
            return answer("{\"title\":\"x\"}");
        });

        ErrorInfo error = failure(handler(spec(List.of("read", "write(docs/adr/**)"), List.of(), Sensitivity.INTERNAL),
                agent), ctx(input(), Sensitivity.INTERNAL));

        assertThat(error.type()).isEqualTo(ErrorInfo.StandardType.AUTHORIZATION.uri());
        assertThat(error.detail()).contains("src/Evil.java").doesNotContain("docs/adr/0001.md");
        assertThat(runs.get(0).outcome()).isEqualTo("refused");
    }

    @Test
    void a_write_inside_the_scope_is_allowed() {
        Scripted agent = new Scripted("scripted", inv -> {
            write(inv.workdir().resolve("docs/adr/0001.md"), "ok");
            return answer("{\"title\":\"x\"}");
        });

        JsonNode result = run(handler(spec(List.of("read", "write(docs/adr/**)"), List.of(), Sensitivity.INTERNAL),
                agent), ctx(input(), Sensitivity.INTERNAL));

        assertThat(result.path("title").asText()).isEqualTo("x");
    }

    @Test
    void without_a_write_tool_any_write_is_refused() {
        Scripted agent = new Scripted("scripted", inv -> {
            write(inv.workdir().resolve("notes.txt"), "x");
            return answer("{\"title\":\"x\"}");
        });

        ErrorInfo error = failure(handler(spec(List.of("read"), List.of(), Sensitivity.INTERNAL), agent),
                ctx(input(), Sensitivity.INTERNAL));

        assertThat(error.type()).isEqualTo(ErrorInfo.StandardType.AUTHORIZATION.uri());
    }

    /** SDD 4.11: with a workspace in the input, the agent works in a clone and its changes leave as a patch. */
    @Test
    void with_a_workspace_the_changes_leave_as_a_patch_in_the_blob_store() throws Exception {
        Path repo = repo();
        String base = git(repo, "rev-parse", "HEAD").trim();
        List<String> payload = new ArrayList<>();
        Scripted agent = new Scripted("scripted", inv -> {
            try {
                payload.add(Files.readString(inv.inputFile()));
            } catch (IOException e) {
                throw new IllegalStateException(e);
            }
            write(inv.workdir().resolve("docs/adr/0001.md"), "decision");
            return answer("{\"title\":\"x\"}");
        });
        ObjectNode in = Json.obj().put("meeting", SECRET);
        in.putObject("workspace").put("repo", repo.toString()).put("base", base);

        JsonNode result = run(handler(spec(List.of("read", "write(docs/adr/**)"), List.of(), Sensitivity.INTERNAL),
                agent), ctx(in, Sensitivity.INTERNAL));

        assertThat(result.path("patch").path("empty").asBoolean()).isFalse();
        assertThat(result.path("patch").path("files").get(0).asText()).isEqualTo("docs/adr/0001.md");
        URI ref = URI.create(result.path("patch").path("ref").asText());
        assertThat(new String(blobs.data.get(ref), StandardCharsets.UTF_8)).contains("decision");
        assertThat(payload.get(0)).doesNotContain("workspace");
        assertThat(git(repo, "status", "--porcelain")).isBlank();
    }

    /** RF8: the tasks the agent asks for come back in the structured output and must be among the contract's tools.tasks. */
    @Test
    void a_task_the_agent_asks_for_must_be_one_the_contract_lists() {
        Scripted ok = new Scripted("scripted", inv -> answer(
                "{\"title\":\"x\",\"requestedTasks\":[{\"task\":\"publish-adr\",\"input\":{}}]}"));
        Scripted bad = new Scripted("scripted", inv -> answer(
                "{\"title\":\"x\",\"requestedTasks\":[{\"task\":\"delete-everything\",\"input\":{}}]}"));
        AgentSpec spec = spec(List.of("read"), List.of("publish-adr"), Sensitivity.INTERNAL);

        JsonNode result = run(handler(spec, ok), ctx(input(), Sensitivity.INTERNAL));
        ErrorInfo error = failure(handler(spec, bad), ctx(input(), Sensitivity.INTERNAL));

        assertThat(result.path("requestedTasks").get(0).path("task").asText()).isEqualTo("publish-adr");
        assertThat(error.type()).isEqualTo(ErrorInfo.StandardType.AUTHORIZATION.uri());
        assertThat(error.detail()).contains("delete-everything");
    }

    @Test
    void a_timeout_and_a_failed_run_are_reported_with_their_own_standard_errors() {
        Scripted slow = new Scripted("scripted", inv -> {
            throw new AgentRuntimeException(AgentRuntimeException.Reason.TIMEOUT, "too slow");
        });
        Scripted broken = new Scripted("scripted", inv -> {
            throw new AgentRuntimeException(AgentRuntimeException.Reason.EXIT, "exit 2");
        });
        AgentSpec spec = spec(List.of("read"), List.of(), Sensitivity.INTERNAL);

        assertThat(failure(handler(spec, slow), ctx(input(), Sensitivity.INTERNAL)).type())
                .isEqualTo(ErrorInfo.TYPE_TIMEOUT);
        assertThat(failure(handler(spec, broken), ctx(input(), Sensitivity.INTERNAL)).type())
                .isEqualTo(ErrorInfo.TYPE_RUNTIME);
        assertThat(runs).extracting(AgentRun::outcome).containsExactly("timeout", "failed");
    }

    private static void write(Path file, String text) {
        try {
            Files.createDirectories(file.getParent());
            Files.writeString(file, text);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private Path repo() throws Exception {
        Path repo = Files.createDirectories(dir.resolve("origin"));
        git(repo, "init", "-q");
        git(repo, "config", "user.email", "t@t");
        git(repo, "config", "user.name", "t");
        git(repo, "config", "core.autocrlf", "false");
        write(repo.resolve("README.md"), "hello\n");
        git(repo, "add", "-A");
        git(repo, "commit", "-q", "-m", "init");
        return repo;
    }

    private static String git(Path in, String... args) throws Exception {
        List<String> command = new ArrayList<>(List.of("git"));
        command.addAll(List.of(args));
        Process p = new ProcessBuilder(command).directory(in.toFile()).redirectErrorStream(true).start();
        String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        p.waitFor();
        return out;
    }
}
