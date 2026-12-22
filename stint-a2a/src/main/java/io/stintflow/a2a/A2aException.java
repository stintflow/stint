package io.stintflow.a2a;

/** A call to an A2A peer that did not give a result: transport, HTTP status or a JSON-RPC error. Never quotes content. */
public final class A2aException extends RuntimeException {

    public A2aException(String message) {
        super(message);
    }

    public A2aException(String message, Throwable cause) {
        super(message, cause);
    }
}
