package io.stintflow.worker.agent;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** SDD 4.7, RF3, CA3: the isolation is the harness's, applied whatever flags the CLI was given. */
class IsolationTest {

    @TempDir
    Path dir;

    static final class Recorder implements ProcessExecutor {
        final List<List<String>> commands = new ArrayList<>();

        @Override
        public ProcessResult run(List<String> command, Path workdir, Duration timeout) {
            commands.add(command);
            return new ProcessResult(0, "ok", false);
        }
    }

    @Test
    void the_command_runs_in_a_container_with_no_network_and_only_the_workspace_writable() {
        ContainerIsolation isolation = new ContainerIsolation("docker", Map.of("claude-code", "stint/claude:1"),
                Network.NONE);
        Path work = dir.resolve("work");
        Path input = dir.resolve("input");

        List<String> wrapped = isolation.wrap("claude-code", List.of("claude", "-p", "go"), work, input);

        assertThat(wrapped).startsWith("docker", "run", "--rm");
        assertThat(wrapped).containsSubsequence("--network", "none");
        assertThat(wrapped).contains(work + ":" + work, input + ":" + input + ":ro", "stint/claude:1");
        assertThat(wrapped.subList(wrapped.indexOf("stint/claude:1") + 1, wrapped.size()))
                .containsExactly("claude", "-p", "go");
    }

    @Test
    void with_the_network_open_the_flag_is_absent() {
        ContainerIsolation isolation = new ContainerIsolation("docker", Map.of("codex", "stint/codex:1"), Network.OPEN);

        assertThat(isolation.wrap("codex", List.of("codex"), dir, dir)).doesNotContain("--network");
    }

    @Test
    void a_runtime_without_an_image_is_refused_rather_than_run_bare() {
        ContainerIsolation isolation = new ContainerIsolation("docker", Map.of(), Network.NONE);

        assertThatThrownBy(() -> isolation.wrap("codex", List.of("codex"), dir, dir))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("codex");
    }

    @Test
    void the_isolated_executor_runs_the_wrapped_command() {
        Recorder inner = new Recorder();
        ContainerIsolation isolation = new ContainerIsolation("docker", Map.of("codex", "stint/codex:1"), Network.NONE);
        ProcessExecutor executor = new IsolatedExecutor(inner, isolation, "codex", dir.resolve("input"));

        executor.run(List.of("codex", "exec"), dir.resolve("work"), Duration.ofSeconds(5));

        assertThat(inner.commands.get(0)).startsWith("docker", "run").contains("--network", "none", "stint/codex:1");
    }

    /** A real process: the time limit kills what is still running (the harness cuts by time, 8c). */
    @Test
    void the_local_executor_kills_a_process_that_outlives_its_time() {
        List<String> command = List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-cp",
                System.getProperty("java.class.path"), SleepMain.class.getName());

        ProcessResult result = new LocalProcessExecutor().run(command, dir, Duration.ofMillis(700));

        assertThat(result.timedOut()).isTrue();
    }

    @Test
    void the_local_executor_returns_the_output_of_a_process_that_ends() {
        List<String> command = List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-cp",
                System.getProperty("java.class.path"), SleepMain.class.getName(), "say");

        ProcessResult result = new LocalProcessExecutor().run(command, dir, Duration.ofSeconds(30));

        assertThat(result.timedOut()).isFalse();
        assertThat(result.exit()).isZero();
        assertThat(result.out()).contains("hello");
    }
}
