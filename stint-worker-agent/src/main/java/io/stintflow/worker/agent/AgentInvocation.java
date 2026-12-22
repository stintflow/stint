package io.stintflow.worker.agent;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * One run of an agent (SDD 4.7). The payload is the file {@code inputFile}, outside the workspace; the
 * {@code instruction} is the participant's own text and never holds the payload (RF5).
 */
public record AgentInvocation(String task, Path workdir, Path inputFile, Path schemaFile, JsonNode schema,
        String instruction, List<String> tools, String model, Duration timeout) {
}
