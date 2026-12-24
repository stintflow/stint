package io.stintflow.cli.command;

import java.io.PrintWriter;
import java.util.Locale;
import java.util.concurrent.Callable;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.stintflow.cli.analysis.ChoreographyGraph;
import io.stintflow.cli.analysis.Definitions;

import picocli.CommandLine.Command;
import picocli.CommandLine.Mixin;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.Spec;

@Command(name = "graph", mixinStandardHelpOptions = true,
        description = "Prints which definition produces and consumes each fact.")
public final class GraphCommand implements Callable<Integer> {

    enum Format {
        text, dot, mermaid
    }

    @Spec
    CommandSpec spec;

    @Mixin
    Sources sources;

    @Option(names = "--format", defaultValue = "text", description = "${COMPLETION-CANDIDATES}")
    Format format;

    @Override
    public Integer call() {
        Definitions definitions = sources.load(spec);
        // a definition that did not load is missing from the map: say so and fail
        Sources.printDiagnostics(spec.commandLine().getErr(), definitions.diagnostics());
        ChoreographyGraph graph = ChoreographyGraph.of(definitions, sources.externals());
        PrintWriter out = spec.commandLine().getOut();
        if (sources.json) {
            ObjectNode json = JsonNodeFactory.instance.objectNode();
            ArrayNode nodes = json.putArray("nodes");
            graph.nodes().forEach(n -> nodes.addObject().put("id", n.id())
                    .put("kind", n.kind().name().toLowerCase(Locale.ROOT)));
            ArrayNode edges = json.putArray("edges");
            graph.edges().forEach(e -> edges.addObject().put("from", e.from()).put("to", e.to())
                    .put("kind", e.kind().name().toLowerCase(Locale.ROOT)));
            Sources.printJson(out, json);
        } else {
            out.print(switch (format) {
                case text -> graph.toText();
                case dot -> graph.toDot();
                case mermaid -> graph.toMermaid();
            });
        }
        return definitions.diagnostics().isEmpty() ? 0 : StintCommand.LINT_ERROR;
    }
}
