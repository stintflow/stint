package io.stintflow.worker.agent;

import java.util.ArrayList;
import java.util.List;

import com.fasterxml.jackson.databind.JsonNode;

import io.stintflow.worker.tools.ToolSpec;

/**
 * Claude Code in headless mode (SDD 4.7, RF2): {@code claude -p}, {@code --output-format json}, {@code --json-schema}
 * and {@code --allowedTools} by tool. The CLI filters tools; it neither scopes writes nor turns the network off — the
 * harness does. The shapes of the flags and of the answer follow the headless mode as researched on 02/12/2026 and are
 * checked against the installed version by {@link #probe()}.
 */
public final class ClaudeCodeRuntime extends CliRuntime {

    public ClaudeCodeRuntime(ProcessExecutor executor, String binary) {
        super(executor, binary);
    }

    @Override
    public String name() {
        return "claude-code";
    }

    @Override
    public Capabilities capabilities() {
        return new Capabilities(true, true, false, false);
    }

    @Override
    protected List<String> requiredFlags() {
        return List.of("--output-format", "--json-schema", "--allowedTools");
    }

    @Override
    public List<String> command(AgentInvocation invocation) {
        List<String> command = new ArrayList<>(List.of(binary, "-p", prompt(invocation), "--output-format", "json",
                "--json-schema", invocation.schema().toString()));
        List<String> allowed = allowed(invocation.tools());
        if (!allowed.isEmpty()) {
            command.addAll(List.of("--allowedTools", String.join(",", allowed)));
        }
        if (invocation.model() != null && !invocation.model().isBlank()) {
            command.addAll(List.of("--model", invocation.model()));
        }
        return command;
    }

    private static List<String> allowed(List<String> tools) {
        List<String> allowed = new ArrayList<>();
        for (String text : tools) {
            ToolSpec tool = ToolSpec.parse(text);
            switch (tool.kind()) {
                case READ -> allowed.addAll(List.of("Read", "Glob", "Grep"));
                case WRITE -> allowed.addAll(List.of("Edit(" + tool.argument() + ")", "Write(" + tool.argument() + ")"));
                case SHELL -> allowed.add("Bash(" + tool.argument() + ":*)");
                case URL -> allowed.add("WebFetch");
                case MCP -> allowed.add("mcp__" + tool.argument());
                default -> throw new IllegalArgumentException("No mapping for the tool " + text);
            }
        }
        return allowed;
    }

    @Override
    protected AgentOutput read(String out) {
        JsonNode root;
        try {
            root = io.stintflow.wire.Json.MAPPER.readTree(out);
        } catch (java.io.IOException e) {
            throw new AgentRuntimeException(AgentRuntimeException.Reason.UNREADABLE, "claude-code did not answer in JSON");
        }
        if (root == null || !root.isObject()) {
            throw new AgentRuntimeException(AgentRuntimeException.Reason.UNREADABLE, "claude-code did not answer in JSON");
        }
        JsonNode answer = root.path("structured_output").isObject() ? root.get("structured_output")
                : json(root.path("result").asText(""), name());
        return new AgentOutput(answer, out, root.path("usage").path("input_tokens").asLong(0),
                root.path("usage").path("output_tokens").asLong(0));
    }
}
