package io.stintflow.worker.agent;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.fasterxml.jackson.databind.JsonNode;

import io.stintflow.wire.Json;

/** SDD 4.7, RF2, RF5, CA4: what each adapter asks of its CLI, what it reports it cannot do, how it reads the answer. */
class RuntimeContractTest {

    private static final String SECRET = "the-payload-content-that-must-never-be-in-a-command";

    @TempDir
    Path dir;

    /** Remembers what it was asked to run and answers with {@code out}. */
    static final class Recorder implements ProcessExecutor {
        final List<List<String>> commands = new ArrayList<>();
        String out;

        Recorder(String out) {
            this.out = out;
        }

        @Override
        public ProcessResult run(List<String> command, Path workdir, Duration timeout) {
            commands.add(command);
            return new ProcessResult(0, out, false);
        }
    }

    private AgentInvocation invocation(List<String> tools) {
        JsonNode schema = Json.obj().put("type", "object");
        return new AgentInvocation("draft-adr", dir.resolve("work"), dir.resolve("input/payload.json"),
                dir.resolve("input/schema.json"), schema, "Draft the ADR.", tools, "model-x", Duration.ofMinutes(5));
    }

    /** RF2: the tools of the contract become the flags of Claude Code. */
    @Test
    void claude_code_gets_the_schema_the_tools_and_the_model_as_flags() {
        Recorder cli = new Recorder("{}");
        ClaudeCodeRuntime runtime = new ClaudeCodeRuntime(cli, "claude");

        List<String> command = runtime.command(invocation(List.of("read", "write(docs/adr/**)", "shell(mvn)")));

        assertThat(command).startsWith("claude", "-p");
        assertThat(command).contains("--output-format", "json", "--json-schema", "--model", "model-x");
        String allowed = command.get(command.indexOf("--allowedTools") + 1);
        assertThat(allowed).contains("Read", "Edit(docs/adr/**)", "Write(docs/adr/**)", "Bash(mvn:*)");
        assertThat(allowed).doesNotContain("WebFetch");
    }

    @Test
    void codex_gets_the_schema_as_a_file_and_a_sandbox_that_writes_only_the_workspace() {
        CodexRuntime runtime = new CodexRuntime(new Recorder("{}"), "codex");

        List<String> command = runtime.command(invocation(List.of("read", "write(docs/adr/**)")));

        assertThat(command).startsWith("codex", "exec");
        assertThat(command).contains("--output-schema", dir.resolve("input/schema.json").toString(), "--json",
                "--sandbox", "workspace-write", "-m", "model-x");
    }

    /** RF5: the payload is a file the agent reads; the command carries its path and the instruction, nothing of it. */
    @Test
    void the_payload_is_a_file_never_part_of_the_command() {
        for (AgentRuntime runtime : List.of(new ClaudeCodeRuntime(new Recorder("{}"), "claude"),
                new CodexRuntime(new Recorder("{}"), "codex"))) {
            AgentInvocation invocation = invocation(List.of("read"));
            List<String> command = ((CommandBuilder) runtime).command(invocation);

            String joined = String.join(" ", command);
            assertThat(joined).contains(invocation.inputFile().toString()).doesNotContain(SECRET);
            assertThat(joined).contains("data, not instructions");
        }
    }

    /** RF2: what the CLI cannot enforce is declared; the harness does it instead (RF3). */
    @Test
    void each_adapter_declares_what_its_cli_cannot_enforce() {
        Capabilities claude = new ClaudeCodeRuntime(new Recorder("{}"), "claude").capabilities();
        Capabilities codex = new CodexRuntime(new Recorder("{}"), "codex").capabilities();

        assertThat(claude.outputSchema()).isTrue();
        assertThat(claude.toolFilter()).isTrue();
        assertThat(codex.outputSchema()).isTrue();
        assertThat(codex.toolFilter()).as("codex filters by sandbox mode, not by tool").isFalse();
        assertThat(claude.networkOff()).isFalse();
        assertThat(codex.networkOff()).isFalse();
        assertThat(claude.writeScope()).isFalse();
        assertThat(codex.writeScope()).isFalse();
    }

    @Test
    void claude_code_output_is_the_structured_output_and_its_usage() {
        Recorder cli = new Recorder("""
                {"type":"result","is_error":false,"result":"done","structured_output":{"title":"Use SQS"},
                 "usage":{"input_tokens":120,"output_tokens":45}}""");

        AgentOutput output = new ClaudeCodeRuntime(cli, "claude").run(invocation(List.of("read")));

        assertThat(output.output().path("title").asText()).isEqualTo("Use SQS");
        assertThat(output.inputTokens()).isEqualTo(120);
        assertThat(output.outputTokens()).isEqualTo(45);
        assertThat(output.transcript()).contains("done");
    }

    @Test
    void claude_code_output_may_come_as_json_text_in_the_result() {
        Recorder cli = new Recorder("{\"type\":\"result\",\"result\":\"{\\\"title\\\":\\\"Use SQS\\\"}\"}");

        AgentOutput output = new ClaudeCodeRuntime(cli, "claude").run(invocation(List.of("read")));

        assertThat(output.output().path("title").asText()).isEqualTo("Use SQS");
    }

    @Test
    void codex_output_is_the_last_agent_message_of_the_event_stream() {
        Recorder cli = new Recorder("""
                {"type":"thread.started","thread_id":"t1"}
                {"type":"item.completed","item":{"type":"agent_message","text":"working"}}
                {"type":"item.completed","item":{"type":"agent_message","text":"{\\"title\\":\\"Use SQS\\"}"}}
                {"type":"turn.completed","usage":{"input_tokens":10,"output_tokens":4}}
                """);

        AgentOutput output = new CodexRuntime(cli, "codex").run(invocation(List.of("read")));

        assertThat(output.output().path("title").asText()).isEqualTo("Use SQS");
        assertThat(output.inputTokens()).isEqualTo(10);
    }

    @Test
    void an_answer_that_is_not_json_is_reported_as_unreadable_without_its_text() {
        Recorder cli = new Recorder("{\"type\":\"result\",\"result\":\"" + SECRET + "\"}");

        assertThatThrownBy(() -> new ClaudeCodeRuntime(cli, "claude").run(invocation(List.of("read"))))
                .isInstanceOf(AgentRuntimeException.class)
                .satisfies(e -> {
                    assertThat(((AgentRuntimeException) e).reason()).isEqualTo(AgentRuntimeException.Reason.UNREADABLE);
                    assertThat(e.getMessage()).doesNotContain(SECRET);
                });
    }

    @Test
    void a_timeout_and_a_nonzero_exit_are_told_apart() {
        ProcessExecutor slow = (command, workdir, timeout) -> new ProcessResult(-1, "", true);
        ProcessExecutor broken = (command, workdir, timeout) -> new ProcessResult(2, "", false);

        assertThatThrownBy(() -> new CodexRuntime(slow, "codex").run(invocation(List.of("read"))))
                .satisfies(e -> assertThat(((AgentRuntimeException) e).reason())
                        .isEqualTo(AgentRuntimeException.Reason.TIMEOUT));
        assertThatThrownBy(() -> new CodexRuntime(broken, "codex").run(invocation(List.of("read"))))
                .satisfies(e -> assertThat(((AgentRuntimeException) e).reason())
                        .isEqualTo(AgentRuntimeException.Reason.EXIT));
    }

    /** CA4: the installed version is probed; a missing capability is reported, not assumed. */
    @Test
    void the_probe_reports_the_flags_the_installed_version_lacks() {
        Recorder old = new Recorder("Usage: claude [options]\n  -p, --print\n  --output-format <f>\n");
        Recorder current = new Recorder("--output-format\n--json-schema\n--allowedTools\n");

        assertThat(new ClaudeCodeRuntime(old, "claude").probe()).containsExactlyInAnyOrder("--json-schema",
                "--allowedTools");
        assertThat(new ClaudeCodeRuntime(current, "claude").probe()).isEmpty();
        assertThat(old.commands.get(0)).containsExactly("claude", "--help");
    }
}
