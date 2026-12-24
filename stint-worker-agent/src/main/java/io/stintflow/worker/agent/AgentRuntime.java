package io.stintflow.worker.agent;

/** The port of SDD 4.7, RF2: one adapter per agent CLI. It never validates trust — the harness does. */
public interface AgentRuntime {

    String name();

    Capabilities capabilities();

    AgentOutput run(AgentInvocation invocation);
}
