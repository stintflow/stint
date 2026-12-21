package io.stintflow.worker.launch;

import java.nio.file.Files;
import java.nio.file.Path;

/** A stand-in for a worker container: records the argument it was started with and exits with the given code. */
public final class ExitMain {

    private ExitMain() {
    }

    public static void main(String[] args) throws Exception {
        Files.writeString(Path.of(args[1]), args[0]);
        System.exit(Integer.parseInt(args[2]));
    }
}
