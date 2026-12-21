package io.stintflow.cli.command;

import java.nio.file.Path;
import java.util.concurrent.Callable;

import io.stintflow.cli.contract.Contract;
import io.stintflow.cli.contract.ContractVerifier;

import picocli.CommandLine.Command;
import picocli.CommandLine.Mixin;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Parameters;
import picocli.CommandLine.Spec;

@Command(name = "verify", mixinStandardHelpOptions = true,
        description = "Checks the contract against the definitions.")
public final class ContractVerifyCommand implements Callable<Integer> {

    @Spec
    CommandSpec spec;

    @Parameters(index = "0", paramLabel = "<contract>")
    Path file;

    @Mixin
    Sources sources;

    @picocli.CommandLine.Option(names = "--strict", description = "A participant without an example is an error.")
    boolean strict;

    @Override
    public Integer call() {
        Contract contract = Contract.load(file);
        return Report.print(spec, sources.json, ContractVerifier.verify(contract, sources.load(spec), strict));
    }
}
