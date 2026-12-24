package io.stintflow.cli.command;

import java.io.PrintWriter;
import java.util.List;
import java.util.Locale;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.stintflow.cli.analysis.Diagnostic;

import picocli.CommandLine.Model.CommandSpec;

/** How lint and verify print their findings, and the exit code they end with. */
final class Report {

    private Report() {
    }

    static int print(CommandSpec spec, boolean json, List<Diagnostic> diagnostics) {
        long errors = diagnostics.stream().filter(d -> d.severity() == Diagnostic.Severity.ERROR).count();
        long warnings = diagnostics.size() - errors;
        PrintWriter out = spec.commandLine().getOut();
        if (json) {
            ObjectNode report = JsonNodeFactory.instance.objectNode();
            ArrayNode list = report.putArray("diagnostics");
            for (Diagnostic d : diagnostics) {
                list.addObject()
                        .put("rule", d.rule())
                        .put("severity", d.severity().name().toLowerCase(Locale.ROOT))
                        .put("file", d.file())
                        .put("line", d.line())
                        .put("column", d.column())
                        .put("message", d.message())
                        .put("fixHint", io.stintflow.cli.analysis.FixHints.of(d.rule()));
            }
            report.put("errors", errors);
            report.put("warnings", warnings);
            Sources.printJson(out, report);
        } else {
            Sources.printDiagnostics(out, diagnostics);
            out.print(errors + " error(s), " + warnings + " warning(s)\n");
        }
        return errors == 0 ? 0 : StintCommand.LINT_ERROR;
    }
}
