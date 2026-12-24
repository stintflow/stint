package io.stintflow.cli.command;

import java.io.PrintWriter;

import io.stintflow.cli.contract.Contract;

import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.ParameterException;
import picocli.CommandLine.Spec;

/** The {@code stint} command (SDD 4.1). Exit codes: 0 ok, 1 lint errors, 2 usage, 3 internal (RF5). */
@Command(name = "stint", mixinStandardHelpOptions = true, version = "stint 0.1.0-SNAPSHOT",
        description = "Checks and maps the choreography of a set of workflow definitions.",
        subcommands = {LintCommand.class, GraphCommand.class, ContractCommand.class,
                ExportCommand.class, SimulateCommand.class, PocCommand.class, UiCommand.class, McpCommand.class, InitCommand.class})
public final class StintCommand implements Runnable {

    static final int LINT_ERROR = 1;
    static final int INTERNAL_ERROR = 3;

    @Spec
    CommandSpec spec;

    @Override
    public void run() {
        throw new ParameterException(spec.commandLine(), "a command is required");
    }

    /** Runs one invocation and returns its exit code. */
    public static int execute(PrintWriter out, PrintWriter err, String... args) {
        CommandLine command = new CommandLine(new StintCommand());
        command.setOut(out);
        command.setErr(err);
        command.setExecutionExceptionHandler((e, line, parsed) -> {
            if (e instanceof Contract.Invalid invalid) {
                // a contract that does not load is a finding, not a crash (SDD 4.2, CA3)
                line.getOut().println(invalid.file() + ":" + invalid.line() + ":1: error [invalid-contract] "
                        + invalid.getMessage());
                return LINT_ERROR;
            }
            line.getErr().println("internal error: " + e);
            return INTERNAL_ERROR;
        });
        return command.execute(args);
    }
}
