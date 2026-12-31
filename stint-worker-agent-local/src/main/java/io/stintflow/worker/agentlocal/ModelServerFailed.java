package io.stintflow.worker.agentlocal;

/** A model server that did not start or did not become ready in time. */
public final class ModelServerFailed extends RuntimeException {

    public ModelServerFailed(String message) {
        super(message);
    }
}
