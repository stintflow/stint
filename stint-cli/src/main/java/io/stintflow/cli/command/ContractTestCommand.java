package io.stintflow.cli.command;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.Callable;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.stintflow.cli.contract.Contract;
import io.stintflow.cli.contract.ContractTests;

import picocli.CommandLine.Command;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.ParameterException;
import picocli.CommandLine.Parameters;
import picocli.CommandLine.Spec;

@Command(name = "test", mixinStandardHelpOptions = true,
        description = "Runs the examples and chains of the contract over the in-memory chain, tasks answered by fixtures.")
public final class ContractTestCommand implements Callable<Integer> {

    @Spec
    CommandSpec spec;

    @Parameters(index = "0", paramLabel = "<contract>")
    Path file;

    @Parameters(index = "1..*", arity = "1..*", paramLabel = "<path>", description = "Definition files or directories.")
    List<Path> paths;

    @Option(names = "--participant", paramLabel = "<id>", description = "Only the tests of this participant.")
    String participant;

    @Option(names = "--type", paramLabel = "<kind>", description = "examples, chains or acceptance.")
    String type;

    @Option(names = "--json", description = "Print JSON.")
    boolean json;

    @Override
    public Integer call() {
        for (Path path : paths) {
            if (!Files.exists(path)) {
                throw new ParameterException(spec.commandLine(), "no such file or directory: " + path);
            }
        }
        if (type != null && !List.of("examples", "example", "chains", "chain", "acceptance").contains(type)) {
            throw new ParameterException(spec.commandLine(), "--type is examples, chains or acceptance");
        }
        List<ContractTests.Result> results = ContractTests.run(Contract.load(file), paths, participant, type);
        boolean ok = ContractTests.ok(results);
        var out = spec.commandLine().getOut();
        if (json) {
            ObjectNode report = JsonNodeFactory.instance.objectNode();
            ArrayNode list = report.putArray("results");
            results.forEach(r -> list.addObject().put("kind", r.kind()).put("name", r.name()).put("status", r.status())
                    .put("message", r.message()).put("line", r.line()));
            report.put("ok", ok);
            Sources.printJson(out, report);
        } else {
            results.forEach(r -> out.print(r.status() + " " + r.kind() + " " + r.name()
                    + (r.message().isEmpty() ? "" : ": " + r.message()) + "\n"));
            out.print(results.stream().filter(r -> r.status().equals("failed")).count() + " failed of " + results.size()
                    + "\n");
        }
        return ok ? 0 : StintCommand.LINT_ERROR;
    }
}
