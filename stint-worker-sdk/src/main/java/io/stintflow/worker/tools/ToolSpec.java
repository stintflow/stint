package io.stintflow.worker.tools;

import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * One inline tool of a participant (SDD 4.5, RF1): the vocabulary the contract declares and every CLI harness maps to
 * its own flags. {@code argument} is the glob, prefix or pattern; {@code null} for {@code read}.
 */
public record ToolSpec(Kind kind, String argument) {

    public enum Kind {
        READ, WRITE, SHELL, URL, MCP
    }

    private static final Pattern WITH_ARGUMENT = Pattern.compile("(write|shell|url)\\((.+)\\)");

    /** @throws IllegalArgumentException when the text is not in the vocabulary, naming it */
    public static ToolSpec parse(String text) {
        if (text.equals("read")) {
            return new ToolSpec(Kind.READ, null);
        }
        if (text.startsWith("mcp:")) {
            return mcp(text.substring(4).trim());
        }
        Matcher matcher = WITH_ARGUMENT.matcher(text);
        if (!matcher.matches()) {
            throw new IllegalArgumentException(text + " is not a tool: read, write(glob), shell(prefix), url(pattern) "
                    + "or mcp: name");
        }
        return new ToolSpec(Kind.valueOf(matcher.group(1).toUpperCase(Locale.ROOT)), matcher.group(2));
    }

    public static ToolSpec mcp(String name) {
        if (name.isBlank()) {
            throw new IllegalArgumentException("mcp: a server name is expected");
        }
        return new ToolSpec(Kind.MCP, name);
    }

    /**
     * Whether holding this tool is enough to hand {@code child} to a subagent (SDD 4.9, RF1): the same tool; a write glob
     * whose prefix, up to its {@code **}, contains the child's; a shell prefix the child's extends. Never anything wider.
     */
    public boolean covers(ToolSpec child) {
        if (kind != child.kind) {
            return false;
        }
        if (equals(child) || kind == Kind.READ) {
            return true;
        }
        return switch (kind) {
            case WRITE -> argument.endsWith("**") && child.argument.startsWith(argument.substring(0, argument.length() - 2));
            case SHELL -> child.argument.startsWith(argument);
            default -> false;
        };
    }

    @Override
    public String toString() {
        return switch (kind) {
            case READ -> "read";
            case MCP -> "mcp:" + argument;
            default -> kind.name().toLowerCase(Locale.ROOT) + "(" + argument + ")";
        };
    }
}
