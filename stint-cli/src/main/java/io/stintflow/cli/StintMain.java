package io.stintflow.cli;

import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;

import io.quarkus.runtime.Quarkus;
import io.quarkus.runtime.QuarkusApplication;
import io.quarkus.runtime.annotations.QuarkusMain;
import io.stintflow.cli.command.StintCommand;

/** The entry point of the {@code stint} executable. */
@QuarkusMain
public final class StintMain implements QuarkusApplication {

    @Override
    public int run(String... args) {
        PrintWriter out = new PrintWriter(System.out, false, StandardCharsets.UTF_8);
        PrintWriter err = new PrintWriter(System.err, true, StandardCharsets.UTF_8);
        int exit = StintCommand.execute(out, err, args);
        out.flush();
        return exit;
    }

    public static void main(String[] args) {
        Quarkus.run(StintMain.class, args);
    }
}
