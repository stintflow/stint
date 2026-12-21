package io.stintflow.cli.command;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.Callable;

import picocli.CommandLine.Command;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.ParameterException;
import picocli.CommandLine.Parameters;
import picocli.CommandLine.Spec;

@Command(name = "init", mixinStandardHelpOptions = true,
        description = "Writes the files that teach a coding agent how to work on the choreography.")
public final class InitCommand implements Callable<Integer> {

    private static final String CYCLE = """
            1. Write the contract first: `stint contract extract <definitions> --domain <name>`, then edit it by hand.
            2. Write a failing test first: an example or a chain under `tests` in the contract. Run
               `stint contract test <contract> <definitions>` and see it fail for the right reason.
            3. Write or change the YAML definition.
            4. `stint lint <definitions>` until it reports no error. Every diagnostic has a `fixHint`.
            5. `stint contract test <contract> <definitions>` until the test passes.
            6. `stint contract verify <contract> <definitions>` (add `--strict` before a release).
            7. `stint simulate --start <ns:name> --input <file> --fixtures <file> <definitions>` to see the whole chain
               by chain id.
            8. Before a new version: `stint contract diff <old> <new>`. A breaking change needs a new major; a removed or
               loosened test needs a human to say `--reviewed`.
            """;

    private static final String TOOLS = """
            The same checks are available over MCP: start `stint mcp` (stdio) and call the tools `lint`,
            `contract_extract`, `contract_verify`, `contract_diff`, `contract_test`, `graph` and `simulate`. Each tool
            returns exactly what the command prints with `--json`; all of them are read only.
            """;

    static final String AGENTS = """
            # Working on this Stint choreography

            Stint workflows talk through facts (CloudEvents), not through a central orchestrator. A domain's published
            language is its contract (`choreography: 1`). Work in this order, and do not skip the failing test:

            %s
            ## Rules

            - Types starting with `io.stintflow.task.`, `.timer.`, `.schedule.`, `.instance.` or `io.stintflow.review.`
              belong to the engine. Never emit or listen to them in the choreography.
            - Do not edit a published fact's schema in place: change the contract and read the diff.
            - A fact nobody listens to, or a listen nobody publishes, is a finding; fix it or declare it `--external`.

            ## Tools

            %s""".formatted(CYCLE.stripTrailing(), TOOLS);

    static final String SKILL = """
            ---
            name: stint-choreography
            description: Use when creating or changing Stint workflow definitions (YAML), a choreography contract, or the facts
              that workflows publish and listen to. Drives the cycle contract, failing test, YAML, lint, passing test, verify.
            ---

            # Stint choreography

            Follow this cycle every time; the failing test comes before the YAML.

            %s
            %s
            When a command prints a diagnostic, apply its `fixHint` and run the command again. Do not silence a rule.
            """.formatted(CYCLE.stripTrailing(), TOOLS);

    @Spec
    CommandSpec spec;

    @Parameters(index = "0", arity = "0..1", paramLabel = "<dir>", defaultValue = ".",
            description = "The project directory.")
    Path dir;

    @Option(names = "--agents", description = "Write AGENTS.md and a skill for coding agents.")
    boolean agents;

    @Option(names = "--force", description = "Overwrite files that already exist.")
    boolean force;

    @Override
    public Integer call() {
        if (!agents) {
            throw new ParameterException(spec.commandLine(), "nothing to write: pass --agents");
        }
        Map<Path, String> files = new LinkedHashMap<>();
        files.put(dir.resolve("AGENTS.md"), AGENTS);
        files.put(dir.resolve(".claude/skills/stint-choreography/SKILL.md"), SKILL);
        if (!force) {
            for (Path file : files.keySet()) {
                if (Files.exists(file)) {
                    spec.commandLine().getErr().println(file.getFileName() + " already exists; nothing was written. "
                            + "Pass --force to overwrite it.");
                    return StintCommand.LINT_ERROR;
                }
            }
        }
        try {
            for (Map.Entry<Path, String> file : files.entrySet()) {
                Files.createDirectories(file.getKey().getParent());
                Files.writeString(file.getKey(), file.getValue(), StandardCharsets.UTF_8);
                spec.commandLine().getOut().print("wrote " + file.getKey().toString().replace('\\', '/') + "\n");
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return 0;
    }
}
