package io.stintflow.cli.command;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import com.fasterxml.jackson.core.util.DefaultIndenter;
import com.fasterxml.jackson.core.util.DefaultPrettyPrinter;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.stintflow.cli.analysis.Definitions;
import io.stintflow.cli.analysis.Diagnostic;
import io.stintflow.cli.analysis.Externals;
import io.stintflow.cli.contract.Contract;

import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.ParameterException;
import picocli.CommandLine.Parameters;

/** The arguments every command over definitions takes, and how they print. */
final class Sources {

    @Parameters(arity = "1..*", paramLabel = "<path>", description = "Definition files or directories.")
    List<Path> paths = new ArrayList<>();

    @Option(names = "--external", paramLabel = "<type>",
            description = "A fact published outside these definitions; a trailing * matches a prefix. Repeatable.")
    List<String> external = new ArrayList<>();

    @Option(names = "--contract", paramLabel = "<file>",
            description = "A choreography contract: what it consumes 'from' another domain is external.")
    Path contract;

    @Option(names = "--json", description = "Print JSON.")
    boolean json;

    Definitions load(CommandSpec spec) {
        for (Path path : paths) {
            if (!Files.exists(path)) {
                throw new ParameterException(spec.commandLine(), "no such file or directory: " + path);
            }
        }
        return Definitions.load(paths);
    }

    Externals externals() {
        List<String> patterns = new ArrayList<>(external);
        if (contract != null) {
            Contract.load(contract).consumes().values().stream().filter(f -> f.from() != null)
                    .forEach(f -> patterns.add(f.type()));
        }
        return new Externals(patterns);
    }

    static void printJson(PrintWriter out, JsonNode node) {
        DefaultPrettyPrinter printer = new DefaultPrettyPrinter();
        printer.indentObjectsWith(new DefaultIndenter("  ", "\n"));
        printer.indentArraysWith(new DefaultIndenter("  ", "\n"));
        try {
            out.print(new ObjectMapper().writer(printer).writeValueAsString(node));
            out.print('\n');
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    static void printDiagnostics(PrintWriter out, List<Diagnostic> diagnostics) {
        for (Diagnostic d : diagnostics) {
            out.print(d.file() + ":" + d.line() + ":" + d.column() + ": " + d.severity().name().toLowerCase(Locale.ROOT)
                    + " [" + d.rule() + "] " + d.message() + "\n");
        }
    }
}
