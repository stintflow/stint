package io.stintflow.cli.command;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;

import io.stintflow.cli.simulate.Simulation;

import picocli.CommandLine.Command;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.ParameterException;
import picocli.CommandLine.Parameters;
import picocli.CommandLine.Spec;

@Command(name = "simulate", mixinStandardHelpOptions = true,
        description = "Runs a chain in memory, answering every task from a fixture, and prints it by chain id.")
public final class SimulateCommand implements Callable<Integer> {

    @Spec
    CommandSpec spec;

    @Parameters(arity = "1..*", paramLabel = "<path>", description = "Definition files or directories.")
    List<Path> paths = new ArrayList<>();

    @Option(names = "--start", paramLabel = "<namespace:name[:version]>", description = "A definition to start.")
    String start;

    @Option(names = "--input", paramLabel = "<file>", description = "The input of --start (JSON or YAML).")
    Path input;

    @Option(names = "--event", paramLabel = "<file>",
            description = "A fact to publish: {type, source, data}. Only the definitions that listen to it start.")
    Path event;

    @Option(names = "--fixtures", paramLabel = "<file>",
            description = "What each task answers: {tasks: {<task>: {output: ...} | {fail: <message>}}}.")
    Path fixtures;

    @Option(names = "--timeout", defaultValue = "PT10S", description = "How long to wait for the chain to settle.")
    Duration timeout;

    @Option(names = "--json", description = "Print JSON.")
    boolean json;

    @Override
    public Integer call() {
        if ((start == null) == (event == null)) {
            throw new ParameterException(spec.commandLine(), "exactly one of --start and --event is required");
        }
        for (Path path : paths) {
            if (!Files.exists(path)) {
                throw new ParameterException(spec.commandLine(), "no such file or directory: " + path);
            }
        }
        ObjectNode timeline;
        try {
            YAMLMapper yaml = new YAMLMapper();
            JsonNode inputNode = input == null ? null : yaml.readTree(input.toFile());
            JsonNode eventNode = event == null ? null : yaml.readTree(event.toFile());
            timeline = Simulation.run(paths, new Simulation.Trigger(start, inputNode, eventNode), fixtures, timeout);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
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
            timeline.get("instances").forEach(i -> out.print(i.get("definition").asText() + " " + i.get("status").asText() + "\n"));
            timeline.get("missingFixtures").forEach(t -> out.print("no fixture for task " + t + "\n"));
            if (!timeline.get("settled").asBoolean()) {
                out.print("the chain did not settle in " + timeout + "\n");
            }
        }
        return timeline.get("ok").asBoolean() ? 0 : StintCommand.LINT_ERROR;
    }
}
