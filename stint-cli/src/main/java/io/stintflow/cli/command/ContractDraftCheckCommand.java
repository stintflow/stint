package io.stintflow.cli.command;

import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.Callable;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.stintflow.cli.analysis.Definitions;
import io.stintflow.cli.analysis.Diagnostic;
import io.stintflow.cli.contract.Contract;
import io.stintflow.cli.contract.ContractDiff;
import io.stintflow.cli.contract.ContractVerifier;

import picocli.CommandLine.Command;
import picocli.CommandLine.Mixin;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;
import picocli.CommandLine.Spec;

/**
 * SDD 4.12, RF1 and RF4: what the contract-authoring plugin runs before it hands a drafted contract over. It lints the
 * definitions, verifies the contract against them and, when there is an earlier version, classifies what changed, then prints
 * the {@code contract-drafted} fact's data (the contract by pointer and hash, never its text). Exit 0 only when neither
 * the lint nor the verify has an error and the diff does not break the version rule; a draft that fails never becomes a fact.
 */
@Command(name = "draft-check", mixinStandardHelpOptions = true,
        description = "Lints and verifies a drafted contract and prints the data of its contract-drafted fact.")
public final class ContractDraftCheckCommand implements Callable<Integer> {

    @Spec
    CommandSpec spec;

    @Parameters(index = "0", paramLabel = "<contract>")
    Path file;

    @Mixin
    Sources sources;

    @Option(names = "--request-id", defaultValue = "unset", description = "The request this draft answers.")
    String requestId;

    @Option(names = "--previous", paramLabel = "<contract>", description = "The accepted version, to classify the change against.")
    Path previous;

    @Override
    public Integer call() {
        ObjectNode out = JsonNodeFactory.instance.objectNode();
        out.put("requestId", requestId);
        out.put("contractRef", file.toString());
        Contract contract;
        try {
            contract = Contract.load(file);
        } catch (IllegalArgumentException e) {
            out.put("contentHash", "");
            counts(out.putObject("lint"), List.of());
            counts(out.putObject("verify"), List.of(new Diagnostic("contract-invalid", Diagnostic.Severity.ERROR,
                    file.toString(), 0, 0, e.getMessage())));
            out.put("ok", false);
            Sources.printJson(spec.commandLine().getOut(), out);
            return StintCommand.LINT_ERROR;
        }
        out.put("contentHash", contract.contentHash());
        Definitions definitions = sources.load(spec);
        List<Diagnostic> lint = definitions.diagnostics();
        List<Diagnostic> verify = ContractVerifier.verify(contract, definitions, false);
        counts(out.putObject("lint"), lint);
        counts(out.putObject("verify"), verify);
        boolean ok = errors(lint) == 0 && errors(verify) == 0;
        if (previous != null) {
            Contract old = Contract.load(previous);
            List<ContractDiff.Change> changes = ContractDiff.between(old, contract);
            boolean breaking = changes.stream().anyMatch(c -> c.kind() == ContractDiff.Kind.BREAKING);
            boolean versionOk = !breaking || contract.major() > old.major();
            ObjectNode diff = out.putObject("diff");
            ArrayNode list = diff.putArray("changes");
            changes.forEach(c -> list.addObject().put("kind", c.kind().name().toLowerCase(Locale.ROOT))
                    .put("path", c.path()).put("message", c.message()));
            diff.put("versionOk", versionOk);
            diff.put("needsReview", changes.stream().anyMatch(c -> c.kind() == ContractDiff.Kind.REVIEW));
            ok = ok && versionOk;
        }
        out.put("ok", ok);
        Sources.printJson(spec.commandLine().getOut(), out);
        return ok ? 0 : StintCommand.LINT_ERROR;
    }

    private static long errors(List<Diagnostic> diagnostics) {
        return diagnostics.stream().filter(d -> d.severity() == Diagnostic.Severity.ERROR).count();
    }

    private static void counts(ObjectNode node, List<Diagnostic> diagnostics) {
        long errors = errors(diagnostics);
        node.put("errors", errors);
        node.put("warnings", diagnostics.size() - errors);
    }
}
