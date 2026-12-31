package io.stintflow.cli.command;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.Callable;

import com.fasterxml.jackson.databind.node.ObjectNode;

import io.stintflow.cli.poc.Poc;

import picocli.CommandLine.Command;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.ParameterException;
import picocli.CommandLine.Parameters;
import picocli.CommandLine.Spec;

/** {@code stint poc run <scenario>} (SDD S.19): runs the PoC of Phase 4, the human deciding on the resident agent's side. */
@Command(name = "poc", mixinStandardHelpOptions = true, description = "Runs the PoC of Phase 4 (SDD S.19).",
        subcommands = PocCommand.Run.class)
public final class PocCommand implements Runnable {

    @Spec
    CommandSpec spec;

    @Override
    public void run() {
        throw new ParameterException(spec.commandLine(), "a command is required: run");
    }

    @Command(name = "run", mixinStandardHelpOptions = true,
            description = "Runs a scenario: a chain where a task is answered by a resident agent over A2A. Tokens come from the "
                    + "environment variables the scenario names, never from the file.")
    public static final class Run implements Callable<Integer> {

        @Spec
        CommandSpec spec;

        @Parameters(paramLabel = "<scenario>", description = "The scenario file (YAML or JSON).")
        Path scenario;

        @Option(names = "--json", description = "Print JSON.")
        boolean json;

        @Override
        public Integer call() {
            if (!Files.isRegularFile(scenario)) {
                throw new ParameterException(spec.commandLine(), "no such file: " + scenario);
            }
            ObjectNode timeline;
            try {
                timeline = Poc.run(Poc.Scenario.load(scenario, System::getenv));
            } catch (IllegalArgumentException e) {
                throw new ParameterException(spec.commandLine(), e.getMessage());
            }
            var out = spec.commandLine().getOut();
            if (json) {
                Sources.printJson(out, timeline);
            } else {
                timeline.get("steps").forEach(step -> out.print(String.format("%3d  %-8s %s%s%n", step.get("seq").asInt(),
                        step.get("kind").asText(), step.get("name").asText(),
                        step.has("status") ? "  [" + step.get("status").asText() + "]" : "")));
                timeline.get("audit").forEach(a -> out.print("audit  " + a.get("route").asText() + "  " + a.get("outcome").asText() + "\n"));
                if (!timeline.get("settled").asBoolean()) {
                    out.print("the chain did not settle in time\n");
                }
            }
            return timeline.get("ok").asBoolean() ? 0 : StintCommand.LINT_ERROR;
        }
    }
}
