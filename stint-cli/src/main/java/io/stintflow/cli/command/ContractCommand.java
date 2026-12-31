package io.stintflow.cli.command;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.concurrent.Callable;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLGenerator;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;

import io.stintflow.cli.analysis.ContractDraft;
import io.stintflow.cli.analysis.Definitions;

import picocli.CommandLine.Command;
import picocli.CommandLine.Mixin;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.ParameterException;
import picocli.CommandLine.Spec;

@Command(name = "contract", mixinStandardHelpOptions = true, description = "The domain's choreography contract.",
        subcommands = {ContractCommand.Extract.class, ContractVerifyCommand.class, ContractDiffCommand.class,
                ContractHashCommand.class, ContractTestCommand.class, ContractDraftCheckCommand.class})
public final class ContractCommand implements Runnable {

    @Spec
    CommandSpec spec;

    @Override
    public void run() {
        throw new ParameterException(spec.commandLine(), "a contract command is required");
    }

    @Command(name = "extract", mixinStandardHelpOptions = true,
            description = "Drafts the contract out of the definitions.")
    public static final class Extract implements Callable<Integer> {

        @Spec
        CommandSpec spec;

        @Mixin
        Sources sources;

        @Option(names = "--domain", description = "Default: the namespace of the definitions, when they share one.")
        String domain;

        @Option(names = "--version-number", defaultValue = "0.1.0", description = "The contract's version.")
        String version;

        @Override
        public Integer call() {
            Definitions definitions = sources.load(spec);
            if (!definitions.diagnostics().isEmpty()) {
                // half a contract would promise less than the domain does
                Sources.printDiagnostics(spec.commandLine().getErr(), definitions.diagnostics());
                return StintCommand.LINT_ERROR;
            }
            if (domain == null) {
                List<String> namespaces = definitions.loaded().stream().map(Definitions.Definition::namespace)
                        .distinct().toList();
                if (namespaces.size() != 1) {
                    throw new ParameterException(spec.commandLine(),
                            "--domain is required: the definitions use the namespaces " + namespaces);
                }
                domain = namespaces.getFirst();
            }
            ObjectNode contract = ContractDraft.of(definitions, sources.externals(), domain, version);
            PrintWriter out = spec.commandLine().getOut();
            if (sources.json) {
                Sources.printJson(out, contract);
            } else {
                try {
                    out.print(YAMLMapper.builder()
                            .disable(YAMLGenerator.Feature.WRITE_DOC_START_MARKER)
                            .build()
                            .writeValueAsString(contract));
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
            return 0;
        }
    }
}
