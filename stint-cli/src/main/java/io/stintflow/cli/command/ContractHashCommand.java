package io.stintflow.cli.command;

import java.nio.file.Path;
import java.util.concurrent.Callable;

import io.stintflow.cli.contract.Contract;

import picocli.CommandLine.Command;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Parameters;
import picocli.CommandLine.Spec;

@Command(name = "hash", mixinStandardHelpOptions = true,
        description = "Prints the SHA-256 of the contract and the schemas it references.")
public final class ContractHashCommand implements Callable<Integer> {

    @Spec
    CommandSpec spec;

    @Parameters(index = "0", paramLabel = "<contract>")
    Path file;

    @Override
    public Integer call() {
        spec.commandLine().getOut().print(Contract.load(file).contentHash() + "\n");
        return 0;
    }
}
