package io.stintflow.worker.agent;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * One run of an agent (SDD 4.7). The payload is the file {@code inputFile}, outside the workspace; the
 * {@code instruction} is the participant's own text and never holds the payload (RF5). {@code subagents} is the harness's
 * MCP server for the subagents of the contract (SDD 4.9, RF2), or {@code null} when there are none.
 */
public record AgentInvocation(String task, Path workdir, Path inputFile, Path schemaFile, JsonNode schema,
        String instruction, List<String> tools, String model, Duration timeout, SubagentMcp subagents) {

    /** An invocation with no subagents. */
    public AgentInvocation(String task, Path workdir, Path inputFile, Path schemaFile, JsonNode schema, String instruction,
            List<String> tools, String model, Duration timeout) {
        this(task, workdir, inputFile, schemaFile, schema, instruction, tools, model, timeout, null);
    }
}
