package io.stintflow.worker.agent;

/** A run that did not give an answer. The message never holds the CLI's text (CA5). */
public final class AgentRuntimeException extends RuntimeException {

    public enum Reason { TIMEOUT, EXIT, UNREADABLE, UNSUPPORTED }

    private final Reason reason;

    public AgentRuntimeException(Reason reason, String message) {
        super(message);
        this.reason = reason;
    }

    public Reason reason() {
        return reason;
    }
}
