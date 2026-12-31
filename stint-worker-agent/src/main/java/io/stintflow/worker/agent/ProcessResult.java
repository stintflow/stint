package io.stintflow.worker.agent;

/** The end of a process: its exit code, what it wrote to the output, and whether it was cut for time. */
public record ProcessResult(int exit, String out, boolean timedOut) {
}
