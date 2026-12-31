package io.stintflow.spi.launch;

import java.net.URI;
import java.util.concurrent.CompletableFuture;

/**
 * Port (SDD 4.6, RF2): brings up the runtime of a participant for one invoke. The payload never travels in the launch
 * (RNF1): only the pointer to the invoke in the blob store does.
 */
public interface WorkerLauncher {

    LaunchCapabilities capabilities();

    /** Starts the runtime of {@code participant} in one-execution mode, reading the invoke at {@code invoke}. */
    CompletableFuture<LaunchHandle> launch(ParticipantRef participant, URI invoke, LaunchBudget budget);
}
