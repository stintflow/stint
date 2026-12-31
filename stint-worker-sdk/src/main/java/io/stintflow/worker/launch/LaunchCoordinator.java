package io.stintflow.worker.launch;

import java.net.URI;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import io.stintflow.spi.launch.LaunchBudget;
import io.stintflow.spi.launch.LaunchHandle;
import io.stintflow.spi.launch.ParticipantRef;
import io.stintflow.spi.launch.WorkerLauncher;

/**
 * Sits in front of a {@link WorkerLauncher} (SDD 4.6): a launch of the same participant, correlation and attempt is
 * one launch (CA3), a participant never runs more than its budget (CA5, a launch over it is refused and the engine's
 * retry tries again), and a run that ends — in error too — frees its slot (CA4).
 */
public final class LaunchCoordinator {

    private static final Duration DEFAULT_TIMEOUT = Duration.ofMinutes(15);

    private final WorkerLauncher launcher;
    private final Map<String, CompletableFuture<LaunchHandle>> launches = new ConcurrentHashMap<>();
    private final Map<String, AtomicInteger> running = new ConcurrentHashMap<>();
    private final Set<String> results = ConcurrentHashMap.newKeySet();

    public LaunchCoordinator(WorkerLauncher launcher) {
        this.launcher = launcher;
    }

    public CompletionStage<LaunchHandle> launch(ParticipantRef participant, String correlationId, int attempt,
            URI invoke) {
        String key = participant.id() + "|" + correlationId + "|" + attempt;
        CompletableFuture<LaunchHandle> mine = new CompletableFuture<>();
        CompletableFuture<LaunchHandle> existing = launches.putIfAbsent(key, mine);
        if (existing != null) {
            return existing;
        }
        AtomicInteger slots = running.computeIfAbsent(participant.id(), id -> new AtomicInteger());
        if (slots.incrementAndGet() > participant.maxConcurrent()) {
            slots.decrementAndGet();
            launches.remove(key);
            mine.completeExceptionally(new LaunchRefused(participant.id() + " is at its budget of "
                    + participant.maxConcurrent() + " at once"));
            return mine;
        }
        launcher.launch(participant, invoke, new LaunchBudget(participant.maxConcurrent(), DEFAULT_TIMEOUT))
                .whenComplete((handle, failure) -> {
                    if (failure != null) {
                        slots.decrementAndGet();
                        launches.remove(key);
                        mine.completeExceptionally(failure);
                    } else {
                        handle.exited().whenComplete((ok, ended) -> slots.decrementAndGet());
                        mine.complete(handle);
                    }
                });
        return mine;
    }

    /** Runs of the participant that were launched and have not ended. */
    public int inFlight(String participant) {
        AtomicInteger slots = running.get(participant);
        return slots == null ? 0 : slots.get();
    }

    /** {@code true} the first time a result of this correlation and attempt arrives; a repeated one is discarded. */
    public boolean acceptResult(String correlationId, int attempt) {
        return results.add(correlationId + "|" + attempt);
    }
}
