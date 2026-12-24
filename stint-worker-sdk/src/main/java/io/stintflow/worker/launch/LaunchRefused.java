package io.stintflow.worker.launch;

/** A launch the coordinator did not make, because the participant is at its concurrency budget. */
public final class LaunchRefused extends RuntimeException {

    public LaunchRefused(String message) {
        super(message);
    }
}
