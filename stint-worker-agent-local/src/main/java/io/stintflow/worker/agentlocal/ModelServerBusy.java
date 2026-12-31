package io.stintflow.worker.agentlocal;

/** A model cannot be started because the RAM is held by models in use. */
public final class ModelServerBusy extends RuntimeException {

    public ModelServerBusy(String message) {
        super(message);
    }
}
