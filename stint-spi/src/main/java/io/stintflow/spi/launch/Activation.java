package io.stintflow.spi.launch;

import java.util.Locale;
import java.util.Optional;

/** SDD 4.6, RF1: how a participant is brought up. {@link #LAZY} (the default) only when an invoke arrives. */
public enum Activation {
    LAZY, WARM, EAGER;

    public static Optional<Activation> parse(String value) {
        if (value == null) {
            return Optional.empty();
        }
        for (Activation activation : values()) {
            if (activation.name().toLowerCase(Locale.ROOT).equals(value.trim().toLowerCase(Locale.ROOT))) {
                return Optional.of(activation);
            }
        }
        return Optional.empty();
    }
}
