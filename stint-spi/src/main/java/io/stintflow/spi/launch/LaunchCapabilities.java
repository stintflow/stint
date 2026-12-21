package io.stintflow.spi.launch;

/** @param oneShot the adapter starts a runtime for one execution and lets it end; @param persistent it keeps one up */
public record LaunchCapabilities(boolean oneShot, boolean persistent) {
}
