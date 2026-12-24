package io.stintflow.worker.agent;

import java.time.Duration;
import java.util.List;

import com.fasterxml.jackson.databind.JsonNode;

import io.stintflow.spi.Sensitivity;

/**
 * A participant {@code kind: agent} as the harness runs it (SDD 4.7, RF1), read from the contract.
 *
 * @param runtimes   {@code harness.runtimes}, most preferred first
 * @param instruction the participant's own text; never the payload
 * @param schema     the schema of the fact it produces
 * @param inlineTools {@code tools.inline}; the write scope is its {@code write(glob)}
 * @param tasks      {@code tools.tasks}: the steps the agent may ask for
 * @param ceiling    the highest level of data the participant may receive
 * @param subagents  the subagents of the contract (SDD 4.9, RF1); depth is 1
 * @param maxAttempts the attempts the workflow gives the task; the escalation fires on the last (SDD 4.9, RF5)
 */
public record AgentSpec(String id, List<String> runtimes, String instruction, JsonNode schema, List<String> inlineTools,
        List<String> tasks, Duration timeout, Sensitivity ceiling, Network network, List<SubagentSpec> subagents,
        int maxAttempts) {

    /** An agent with no subagents and a single attempt. */
    public AgentSpec(String id, List<String> runtimes, String instruction, JsonNode schema, List<String> inlineTools,
            List<String> tasks, Duration timeout, Sensitivity ceiling, Network network) {
        this(id, runtimes, instruction, schema, inlineTools, tasks, timeout, ceiling, network, List.of(), 1);
    }
}
