package io.stintflow.spi.launch;

/** A participant to bring up, with how and how many at once (the contract's {@code activation} and {@code budget}). */
public record ParticipantRef(String id, Activation activation, int maxConcurrent) {

    public ParticipantRef {
        if (id == null || id.isBlank()) {
            throw new IllegalArgumentException("A participant id is required");
        }
        activation = activation == null ? Activation.LAZY : activation;
        if (maxConcurrent < 1) {
            throw new IllegalArgumentException("maxConcurrent must be at least 1");
        }
    }
}
