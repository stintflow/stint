package io.stintflow.worker.agent;

/**
 * What a runtime's own CLI enforces (SDD 4.7, RF2). What it does not, the harness does (RF3): the answer is always
 * validated, the write scope always checked, the container always the isolation.
 *
 * @param outputSchema the CLI takes the answer's schema and shapes its output by it
 * @param toolFilter   the CLI filters tools one by one
 * @param writeScope   the CLI restricts writes to a glob
 * @param networkOff   the CLI can turn the network off by itself
 */
public record Capabilities(boolean outputSchema, boolean toolFilter, boolean writeScope, boolean networkOff) {
}
