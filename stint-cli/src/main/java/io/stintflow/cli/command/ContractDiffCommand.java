package io.stintflow.cli.command;

import java.io.PrintWriter;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.Callable;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.stintflow.cli.contract.Contract;
import io.stintflow.cli.contract.ContractDiff;

import picocli.CommandLine.Command;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;
import picocli.CommandLine.Spec;

@Command(name = "diff", mixinStandardHelpOptions = true,
        description = "Classifies what changed between two versions; a breaking change requires a new major.")
public final class ContractDiffCommand implements Callable<Integer> {

    @Spec
    CommandSpec spec;

    @Parameters(index = "0", paramLabel = "<old>")
    Path before;

    @Parameters(index = "1", paramLabel = "<new>")
    Path after;

    @Option(names = "--json", description = "Print JSON.")
    boolean json;

    @Option(names = "--reviewed", description = "A removed or loosened test was reviewed; do not fail for it.")
    boolean reviewed;

    @Override
    public Integer call() {
        Contract old = Contract.load(before);
        Contract next = Contract.load(after);
        List<ContractDiff.Change> changes = ContractDiff.between(old, next);
        boolean breaking = changes.stream().anyMatch(c -> c.kind() == ContractDiff.Kind.BREAKING);
        boolean versionOk = !breaking || next.major() > old.major();
        boolean needsReview = !reviewed && changes.stream().anyMatch(c -> c.kind() == ContractDiff.Kind.REVIEW);
        PrintWriter out = spec.commandLine().getOut();
        if (json) {
            ObjectNode report = JsonNodeFactory.instance.objectNode();
            ArrayNode list = report.putArray("changes");
            changes.forEach(c -> list.addObject().put("kind", c.kind().name().toLowerCase(Locale.ROOT))
                    .put("path", c.path()).put("message", c.message()));
            report.put("versionOk", versionOk);
            report.put("needsReview", needsReview);
            Sources.printJson(out, report);
        } else {
            changes.forEach(c -> out.print(c.kind().name().toLowerCase(Locale.ROOT) + " " + c.path() + ": "
                    + c.message() + "\n"));
            if (!versionOk) {
                out.print("a breaking change requires a major above " + old.major() + ", got " + next.version() + "\n");
            }
        }
        if (needsReview && !json) {
            out.print("a test was removed or loosened; pass --reviewed once someone has looked\n");
        }
        return versionOk && !needsReview ? 0 : StintCommand.LINT_ERROR;
    }
}
