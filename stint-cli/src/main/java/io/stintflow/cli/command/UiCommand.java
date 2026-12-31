package io.stintflow.cli.command;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;

import io.stintflow.cli.simulate.Simulation;
import io.stintflow.cli.ui.UiServer;

import picocli.CommandLine.Command;
import picocli.CommandLine.Mixin;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.Spec;

@Command(name = "ui", mixinStandardHelpOptions = true,
        description = "Serves a read-only page of the choreography on localhost, for as long as this process lives.")
public final class UiCommand implements Callable<Integer> {

    @Spec
    CommandSpec spec;

    @Mixin
    Sources sources;

    @Option(names = "--port", defaultValue = "0", description = "0 picks a free port.")
    int port;

    @Option(names = "--start", paramLabel = "<namespace:name>", description = "Simulate this chain and show its timeline.")
    String start;

    @Option(names = "--input", paramLabel = "<file>", description = "The input of --start.")
    Path input;

    @Option(names = "--fixtures", paramLabel = "<file>", description = "The task fixtures of the simulation.")
    Path fixtures;

    @Option(names = "--poc", paramLabel = "<scenario>", description = "Run the PoC scenario (SDD S.19) and show its timeline.")
    Path poc;

    @Option(names = "--against", paramLabel = "<contract>", description = "An older contract to show the diff with.")
    Path against;

    @Option(names = "--blobstore", paramLabel = "<host:port>", description = "For the OpenShell policy of the residents.")
    String blobstore;

    @Option(names = "--stint", paramLabel = "<host:port>", description = "For the OpenShell policy of the residents.")
    String stint;

    @Override
    public Integer call() throws InterruptedException {
        sources.load(spec);
        List<String> external = new ArrayList<>(sources.external);
        try (UiServer ui = UiServer.start(sources.paths, external, sources.contract, port, new UiServer.Options(against, blobstore, stint))) {
            if (start != null) {
                JsonNode in = input == null ? null : new YAMLMapper().readTree(input.toFile());
                ui.timeline(Simulation.run(sources.paths, new Simulation.Trigger(start, in, null), fixtures,
                        Duration.ofSeconds(10)));
            }
            if (poc != null) {
                try {
                    ui.timeline(io.stintflow.cli.poc.Poc.run(io.stintflow.cli.poc.Poc.Scenario.load(poc, System::getenv)));
                } catch (IllegalArgumentException e) {
                    throw new picocli.CommandLine.ParameterException(spec.commandLine(), e.getMessage());
                }
            }
            spec.commandLine().getOut().print("http://127.0.0.1:" + ui.port() + "/\n");
            spec.commandLine().getOut().flush();
            new CountDownLatch(1).await();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return 0;
    }
}
