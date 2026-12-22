package io.stintflow.worker.agent;

import java.util.List;

import com.fasterxml.jackson.databind.JsonNode;

import io.stintflow.spi.Sensitivity;

/**
 * A subagent of the contract (SDD 4.9, RF1): its tools are a subset of its parent's, its budget a slice of the parent's,
 * its calls limited per invocation of the parent, its answer shaped by a schema. Depth is 1: it has no subagents.
 *
 * @param model    a configuration reference, resolved by the policy, never a fixed model name
 * @param budget   tokens the subagent may use in one invocation of the parent
 * @param ceiling  the highest level of data it may receive
 */
public record SubagentSpec(String id, String role, String runtime, String model, List<String> tools, long budget,
        int maxCalls, JsonNode schema, Sensitivity ceiling) {
}
