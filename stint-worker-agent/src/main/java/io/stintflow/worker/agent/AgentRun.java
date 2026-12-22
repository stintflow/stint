package io.stintflow.worker.agent;

import java.net.URI;

/**
 * What is recorded of a run (SDD 4.7, RF7): ids, names, counts and times — never the prompt, the payload or the answer
 * (CA5). The transcript is a pointer to the blob store.
 *
 * @param outcome ok, invalid, refused, timeout or failed
 * @param parent  the task of the agent that called this one as a subagent (SDD 4.9, RF9), or {@code null}
 */
public record AgentRun(String task, String instanceId, String chainId, String runtime, String model, long durationMs,
        String outcome, URI transcript, long inputTokens, long outputTokens, String parent) {
}
