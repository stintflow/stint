package io.stintflow.cli.mcp;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.PrintWriter;

/** The MCP server of SDD 4.3 (stdio). */
public final class McpServer {

    public interface Runner {
        Result run(String... args);
    }

    public record Result(int exit, String out, String err) {
    }

    public McpServer(Runner runner) {
    }

    public void serve(BufferedReader in, PrintWriter out) throws IOException {
        throw new UnsupportedOperationException("SDD 4.3: not implemented");
    }
}
