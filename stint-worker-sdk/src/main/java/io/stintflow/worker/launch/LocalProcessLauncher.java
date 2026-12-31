package io.stintflow.worker.launch;

import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;

import io.stintflow.spi.launch.LaunchBudget;
import io.stintflow.spi.launch.LaunchCapabilities;
import io.stintflow.spi.launch.LaunchHandle;
import io.stintflow.spi.launch.ParticipantRef;
import io.stintflow.spi.launch.WorkerLauncher;

/**
 * The local adapter (SDD 4.6, RF4): one subprocess per invoke, started from a command template whose {@code {invoke}}
 * is replaced by the pointer — only the pointer, never the payload (RNF1). Nothing is up between runs.
 */
public final class LocalProcessLauncher implements WorkerLauncher {

    public static final String PLACEHOLDER = "{invoke}";

    private final List<String> template;
    private final AtomicInteger running = new AtomicInteger();
    private final AtomicInteger sequence = new AtomicInteger();

    public LocalProcessLauncher(List<String> template) {
        if (template.stream().noneMatch(part -> part.contains(PLACEHOLDER))) {
            throw new IllegalArgumentException("The command must carry " + PLACEHOLDER + " where the pointer goes");
        }
        this.template = List.copyOf(template);
    }

    @Override
    public LaunchCapabilities capabilities() {
        return new LaunchCapabilities(true, false);
    }

    /** Processes started and not yet ended. */
    public int running() {
        return running.get();
    }

    @Override
    public CompletableFuture<LaunchHandle> launch(ParticipantRef participant, URI invoke, LaunchBudget budget) {
        List<String> command = new ArrayList<>();
        template.forEach(part -> command.add(part.replace(PLACEHOLDER, invoke.toString())));
        try {
            Process process = new ProcessBuilder(command).inheritIO().start();
            running.incrementAndGet();
            String id = participant.id() + "-" + sequence.incrementAndGet() + "-" + process.pid();
            CompletableFuture<Void> exited = new CompletableFuture<>();
            process.onExit().thenAccept(done -> {
                running.decrementAndGet();
                if (done.exitValue() == 0) {
                    exited.complete(null);
                } else {
                    exited.completeExceptionally(new IllegalStateException(id + " ended with exit code "
                            + done.exitValue()));
                }
            });
            return CompletableFuture.completedFuture(new LaunchHandle() {
                @Override
                public String id() {
                    return id;
                }

                @Override
                public CompletionStage<Void> exited() {
                    return exited;
                }
            });
        } catch (IOException e) {
            return CompletableFuture.failedFuture(e);
        }
    }
}
