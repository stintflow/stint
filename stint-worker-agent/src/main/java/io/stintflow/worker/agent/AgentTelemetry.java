package io.stintflow.worker.agent;

/** Where the runs are recorded: spans with the chain id, in the adapters of the observability module. */
@FunctionalInterface
public interface AgentTelemetry {

    void record(AgentRun run);
}
