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
        description = "The contract for those outside the Stint ecosystem.", subcommands = {ExportCommand.AsyncApi.class, ExportCommand.OpenShellPolicy.class})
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

    /** SDD 4.8, RF10: the egress a resident inside OpenShell needs — the BlobStore and the Stint route, nothing else. */
    @Command(name = "openshell-policy", mixinStandardHelpOptions = true,
            description = "Egress policy for the residents of the contract (deny by default).")
    public static final class OpenShellPolicy implements Callable<Integer> {

        @Spec
        CommandSpec spec;

        @Parameters(index = "0", paramLabel = "<contract>")
        Path file;

        @Option(names = "--blobstore", required = true, description = "host:port of the BlobStore.")
        String blobstore;

        @Option(names = "--stint", required = true, description = "host:port of the Stint route.")
        String stint;

        @Option(names = "--json", description = "Print JSON.")
        boolean json;

        @Override
        public Integer call() {
            var policy = com.fasterxml.jackson.databind.node.JsonNodeFactory.instance.objectNode();
            policy.put("version", 1).put("defaultEgress", "deny");
            var residents = policy.putObject("residents");
            Contract.load(file).residents().forEach((id, resident) -> {
                var egress = residents.putObject(id).putArray("egress");
                egress.addObject().put("host", blobstore).put("purpose", "blobstore");
                egress.addObject().put("host", stint).put("purpose", "stint");
            });
            if (json) {
                Sources.printJson(spec.commandLine().getOut(), policy);
                return 0;
            }
            try {
                spec.commandLine().getOut().print(YAMLMapper.builder()
                        .disable(YAMLGenerator.Feature.WRITE_DOC_START_MARKER).build().writeValueAsString(policy));
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return 0;
        }
    }
}
