package io.stintflow.cli.command;

import java.util.List;
import java.util.concurrent.Callable;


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
        return Report.print(spec, sources.json, diagnostics);
    }
}
