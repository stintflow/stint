package io.stintflow.worker.launch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.stintflow.spi.launch.Activation;
import io.stintflow.spi.launch.LaunchBudget;
import io.stintflow.spi.launch.LaunchHandle;
import io.stintflow.spi.launch.ParticipantRef;

/** SDD 4.6, RF4 and CA1: the local adapter starts a process per invoke and nothing stays up afterwards. */
class LocalProcessLauncherTest {

    private static final ParticipantRef DEV = new ParticipantRef("dev", Activation.LAZY, 1);
    private static final LaunchBudget BUDGET = new LaunchBudget(1, Duration.ofSeconds(60));

    @TempDir
    Path dir;

    private LocalProcessLauncher launcher(String exitCode, Path marker) {
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        return new LocalProcessLauncher(List.of(java, "-cp", System.getProperty("java.class.path"),
                "io.stintflow.worker.launch.ExitMain", "{invoke}", marker.toString(), exitCode));
    }

    @Test
    void a_process_starts_with_the_pointer_only_and_has_ended_when_the_run_is_done() throws Exception {
        Path marker = dir.resolve("started.txt");
        LocalProcessLauncher launcher = launcher("0", marker);
        assertThat(marker).doesNotExist();

        LaunchHandle handle = launcher.launch(DEV, URI.create("mem://invokes/c-1"), BUDGET).get(30, TimeUnit.SECONDS);
        handle.exited().toCompletableFuture().get(60, TimeUnit.SECONDS);

        assertThat(Files.readString(marker)).isEqualTo("mem://invokes/c-1");
        assertThat(launcher.running()).isZero();
        assertThat(launcher.capabilities().oneShot()).isTrue();
        assertThat(launcher.capabilities().persistent()).isFalse();
    }

    @Test
    void a_process_that_exits_with_an_error_fails_its_handle() throws Exception {
        LocalProcessLauncher launcher = launcher("3", dir.resolve("started.txt"));

        LaunchHandle handle = launcher.launch(DEV, URI.create("mem://invokes/c-1"), BUDGET).get(30, TimeUnit.SECONDS);

        assertThatThrownBy(() -> handle.exited().toCompletableFuture().get(60, TimeUnit.SECONDS))
                .hasMessageContaining("exit code 3");
        assertThat(launcher.running()).isZero();
    }

    @Test
    void a_command_that_cannot_start_fails_the_launch() {
        LocalProcessLauncher launcher = new LocalProcessLauncher(List.of(dir.resolve("no-such-binary").toString(),
                "{invoke}"));

        assertThatThrownBy(() -> launcher.launch(DEV, URI.create("mem://x"), BUDGET).get(30, TimeUnit.SECONDS))
                .hasRootCauseInstanceOf(IOException.class);
    }

    @Test
    void a_command_without_the_pointer_placeholder_is_refused() {
        assertThatThrownBy(() -> new LocalProcessLauncher(List.of("java", "-version")))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("{invoke}");
    }
}
