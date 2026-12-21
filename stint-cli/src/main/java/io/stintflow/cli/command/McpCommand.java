package io.stintflow.cli.command;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Callable;

import io.stintflow.cli.mcp.McpServer;

import picocli.CommandLine.Command;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Spec;

@Command(name = "mcp", mixinStandardHelpOptions = true,
        description = "Serves the read-only checks as MCP tools on stdin and stdout.")
public final class McpCommand implements Callable<Integer> {

    @Spec
    CommandSpec spec;

    /** A server whose tools are this CLI's own commands. */
    public static McpServer server() {
        return new McpServer(args -> {
            StringWriter out = new StringWriter();
            StringWriter err = new StringWriter();
            PrintWriter o = new PrintWriter(out);
            PrintWriter e = new PrintWriter(err);
            int exit = StintCommand.execute(o, e, args);
            o.flush();
            e.flush();
            return new McpServer.Result(exit, out.toString().replace("\r\n", "\n"), err.toString().replace("\r\n", "\n"));
        });
    }

    @Override
    public Integer call() {
        try {
            server().serve(new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8)),
                    spec.commandLine().getOut());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return 0;
    }
}
