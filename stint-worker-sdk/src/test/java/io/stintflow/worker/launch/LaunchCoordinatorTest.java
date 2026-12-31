package io.stintflow.worker.launch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;

import org.junit.jupiter.api.Test;

import io.stintflow.spi.launch.Activation;
import io.stintflow.spi.launch.LaunchBudget;
import io.stintflow.spi.launch.LaunchCapabilities;
import io.stintflow.spi.launch.LaunchHandle;
import io.stintflow.spi.launch.ParticipantRef;
import io.stintflow.spi.launch.WorkerLauncher;

/** SDD 4.6: nothing runs before the invoke, a launch twice is one, the budget holds and a dead container frees its slot. */
class LaunchCoordinatorTest {

    static final class Fake implements WorkerLauncher {
        final List<CompletableFuture<Void>> exits = new ArrayList<>();
        final List<URI> launched = new ArrayList<>();

        @Override
        public LaunchCapabilities capabilities() {
            return new LaunchCapabilities(true, false);
        }

        @Override
        public CompletableFuture<LaunchHandle> launch(ParticipantRef participant, URI invoke, LaunchBudget budget) {
            launched.add(invoke);
            CompletableFuture<Void> exit = new CompletableFuture<>();
            exits.add(exit);
            String id = "run-" + launched.size();
            return CompletableFuture.completedFuture(new LaunchHandle() {
                @Override
                public String id() {
                    return id;
                }

                @Override
                public CompletionStage<Void> exited() {
                    return exit;
                }
            });
        }
    }

    private static final ParticipantRef DEV = new ParticipantRef("dev", Activation.LAZY, 2);
    private static final URI INVOKE = URI.create("mem://invokes/c-1");

    /** CA1 */
    @Test
    void lazy_nothing_is_launched_until_an_invoke_arrives() {
        Fake launcher = new Fake();
        LaunchCoordinator coordinator = new LaunchCoordinator(launcher);

        assertThat(launcher.launched).isEmpty();
        assertThat(coordinator.inFlight("dev")).isZero();

        coordinator.launch(DEV, "c-1", 1, INVOKE).toCompletableFuture().join();

        assertThat(launcher.launched).containsExactly(INVOKE);
        assertThat(coordinator.inFlight("dev")).isEqualTo(1);
        launcher.exits.get(0).complete(null);
        assertThat(coordinator.inFlight("dev")).isZero();
    }

    /** CA3 */
    @Test
    void a_duplicate_launch_is_one_launch_and_a_repeated_result_is_discarded() {
        Fake launcher = new Fake();
        LaunchCoordinator coordinator = new LaunchCoordinator(launcher);

        LaunchHandle first = coordinator.launch(DEV, "c-1", 1, INVOKE).toCompletableFuture().join();
        LaunchHandle again = coordinator.launch(DEV, "c-1", 1, INVOKE).toCompletableFuture().join();
        LaunchHandle retry = coordinator.launch(DEV, "c-1", 2, INVOKE).toCompletableFuture().join();

        assertThat(again.id()).isEqualTo(first.id());
        assertThat(retry.id()).isNotEqualTo(first.id());
        assertThat(launcher.launched).hasSize(2);
        assertThat(coordinator.acceptResult("c-1", 1)).isTrue();
        assertThat(coordinator.acceptResult("c-1", 1)).isFalse();
        assertThat(coordinator.acceptResult("c-1", 2)).isTrue();
    }

    /** CA5 */
    @Test
    void the_concurrency_budget_of_the_participant_holds_and_a_finished_run_frees_a_slot() {
        Fake launcher = new Fake();
        LaunchCoordinator coordinator = new LaunchCoordinator(launcher);
        coordinator.launch(DEV, "c-1", 1, INVOKE).toCompletableFuture().join();
        coordinator.launch(DEV, "c-2", 1, INVOKE).toCompletableFuture().join();

        assertThatThrownBy(() -> coordinator.launch(DEV, "c-3", 1, INVOKE).toCompletableFuture().join())
                .isInstanceOf(CompletionException.class).hasCauseInstanceOf(LaunchRefused.class)
                .hasMessageContaining("dev");
        assertThat(launcher.launched).hasSize(2);

        launcher.exits.get(0).complete(null);
        coordinator.launch(DEV, "c-3", 1, INVOKE).toCompletableFuture().join();

        assertThat(launcher.launched).hasSize(3);
        assertThat(coordinator.inFlight("dev")).isEqualTo(2);
        assertThat(coordinator.inFlight("other")).isZero();
    }

    /** CA4: the run that dies frees its slot, and the failure is on its handle for the engine's timeout and retry. */
    @Test
    void a_container_that_dies_frees_its_slot_and_can_be_launched_again_for_the_next_attempt() {
        Fake launcher = new Fake();
        LaunchCoordinator coordinator = new LaunchCoordinator(launcher);
        LaunchHandle handle = coordinator.launch(DEV, "c-1", 1, INVOKE).toCompletableFuture().join();

        launcher.exits.get(0).completeExceptionally(new IllegalStateException("killed"));

        assertThatThrownBy(() -> handle.exited().toCompletableFuture().join()).hasMessageContaining("killed");
        assertThat(coordinator.inFlight("dev")).isZero();
        LaunchHandle next = coordinator.launch(DEV, "c-1", 2, INVOKE).toCompletableFuture().join();
        assertThat(next.id()).isNotEqualTo(handle.id());
    }

    @Test
    void the_participant_ref_and_the_budget_are_validated() {
        assertThatThrownBy(() -> new ParticipantRef("dev", Activation.LAZY, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new LaunchBudget(0, Duration.ofMinutes(1))).isInstanceOf(IllegalArgumentException.class);
        assertThat(Activation.parse("warm")).contains(Activation.WARM);
        assertThat(Activation.parse("hot")).isEmpty();
        assertThat(Activation.parse(null)).isEmpty();
    }
}
