package io.stintflow.spi.launch;

import java.util.concurrent.CompletionStage;

/** A runtime that was started. {@link #exited()} completes when it ends, exceptionally when it ended in error. */
public interface LaunchHandle {

    String id();

    CompletionStage<Void> exited();
}
