package io.stintflow.cli.command;

import io.stintflow.cli.mcp.McpServer;

/** {@code stint mcp} (SDD 4.3). */
public final class McpCommand {

    private McpCommand() {
    }

    public static McpServer server() {
        throw new UnsupportedOperationException("SDD 4.3: not implemented");
    }
}
