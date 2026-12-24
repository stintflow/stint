package io.stintflow.worker.agent;

import java.util.ArrayList;
import java.util.List;

import com.fasterxml.jackson.databind.JsonNode;

import io.stintflow.worker.tools.ToolSpec;

/**
 * Codex in headless mode (SDD 4.7, RF2): {@code codex exec}, {@code --output-schema} (a file), {@code --json} (JSONL
 * events). Codex does not filter by tool but by sandbox: with a {@code write} tool the sandbox is
 * {@code workspace-write}, without one {@code read-only}; the finer scope is the harness's.
 */
public final class CodexRuntime extends CliRuntime {

    public CodexRuntime(ProcessExecutor executor, String binary) {
        super(executor, binary);
    }

    @Override
    public String name() {
        return "codex";
    }

    @Override
    public Capabilities capabilities() {
        return new Capabilities(true, false, false, false);
    }

    @Override
    protected List<String> requiredFlags() {
        return List.of("--output-schema", "--json", "--sandbox");
    }

    @Override
    public List<String> command(AgentInvocation invocation) {
        boolean writes = invocation.tools().stream().anyMatch(t -> ToolSpec.parse(t).kind() == ToolSpec.Kind.WRITE);
        List<String> command = new ArrayList<>(List.of(binary, "exec", "--output-schema",
                invocation.schemaFile().toString(), "--json", "--sandbox", writes ? "workspace-write" : "read-only"));
        if (invocation.model() != null && !invocation.model().isBlank()) {
            command.addAll(List.of("-m", invocation.model()));
        }
        command.add(prompt(invocation));
        return command;
    }

    @Override
    protected AgentOutput read(String out) {
        String lastMessage = null;
        long in = 0;
        long outTokens = 0;
        for (String line : out.split("\\R")) {
            if (line.isBlank()) {
                continue;
            }
            JsonNode event;
            try {
                event = io.stintflow.wire.Json.MAPPER.readTree(line);
            } catch (java.io.IOException e) {
                continue;
            }
            JsonNode item = event.path("item");
            if ("item.completed".equals(event.path("type").asText()) && "agent_message".equals(item.path("type").asText())) {
                lastMessage = item.path("text").asText();
            }
            if ("turn.completed".equals(event.path("type").asText())) {
                in += event.path("usage").path("input_tokens").asLong(0);
                outTokens += event.path("usage").path("output_tokens").asLong(0);
            }
        }
        if (lastMessage == null) {
            throw new AgentRuntimeException(AgentRuntimeException.Reason.UNREADABLE, "codex gave no final message");
        }
        return new AgentOutput(json(lastMessage, name()), out, in, outTokens);
    }
}
