package io.stintflow.cli.command;

import java.io.PrintWriter;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.Callable;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.stintflow.cli.analysis.ChoreographyRules;
import io.stintflow.cli.analysis.Diagnostic;

import picocli.CommandLine.Command;
import picocli.CommandLine.Mixin;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Spec;

@Command(name = "lint", mixinStandardHelpOptions = true,
        description = "Loads the definitions in strict mode and checks the choreography between them.")
public final class LintCommand implements Callable<Integer> {

    @Spec
    CommandSpec spec;

    @Mixin
    Sources sources;

    @Override
    public Integer call() {
        List<Diagnostic> diagnostics = ChoreographyRules.lint(sources.load(spec), sources.externals());
        long errors = diagnostics.stream().filter(d -> d.severity() == Diagnostic.Severity.ERROR).count();
        long warnings = diagnostics.size() - errors;
        PrintWriter out = spec.commandLine().getOut();
        if (sources.json) {
            ObjectNode report = JsonNodeFactory.instance.objectNode();
            ArrayNode list = report.putArray("diagnostics");
            for (Diagnostic d : diagnostics) {
                list.addObject()
                        .put("rule", d.rule())
                        .put("severity", d.severity().name().toLowerCase(Locale.ROOT))
                        .put("file", d.file())
                        .put("line", d.line())
                        .put("column", d.column())
                        .put("message", d.message());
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
