package io.stintflow.cli.command;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.concurrent.Callable;

import com.fasterxml.jackson.dataformat.yaml.YAMLGenerator;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;

import io.stintflow.cli.contract.AsyncApiExport;
import io.stintflow.cli.contract.Contract;

import picocli.CommandLine.Command;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.ParameterException;
import picocli.CommandLine.Parameters;
import picocli.CommandLine.Spec;

@Command(name = "export", mixinStandardHelpOptions = true,
        description = "The contract for those outside the Stint ecosystem.", subcommands = ExportCommand.AsyncApi.class)
public final class ExportCommand implements Runnable {

    @Spec
    CommandSpec spec;

    @Override
    public void run() {
        throw new ParameterException(spec.commandLine(), "an export format is required");
    }

    @Command(name = "asyncapi", mixinStandardHelpOptions = true, description = "AsyncAPI 3.0.0.")
    public static final class AsyncApi implements Callable<Integer> {

        @Spec
        CommandSpec spec;

        @Parameters(index = "0", paramLabel = "<contract>")
        Path file;

        @Option(names = "--json", description = "Print JSON.")
        boolean json;

        @Override
        public Integer call() {
            var document = AsyncApiExport.of(Contract.load(file));
            if (json) {
                Sources.printJson(spec.commandLine().getOut(), document);
                return 0;
            }
            try {
                spec.commandLine().getOut().print(YAMLMapper.builder()
                        .disable(YAMLGenerator.Feature.WRITE_DOC_START_MARKER)
                        .build()
                        .writeValueAsString(document));
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return 0;
        }
    }
}
