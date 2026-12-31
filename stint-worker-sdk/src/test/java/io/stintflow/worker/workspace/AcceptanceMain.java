package io.stintflow.worker.workspace;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/** A stand-in for the acceptance tests: records that it ran, and fails when the working directory holds a FAIL file. */
public final class AcceptanceMain {

    private AcceptanceMain() {
    }

    public static void main(String[] args) throws Exception {
        Files.writeString(Path.of(args[0]), "run\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        System.exit(Files.exists(Path.of("FAIL")) ? 1 : 0);
    }
}
