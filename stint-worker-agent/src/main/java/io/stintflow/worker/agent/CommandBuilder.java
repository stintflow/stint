package io.stintflow.worker.agent;

import java.util.List;

/** An adapter that can say the command it would run — what the contract tests (CA4) read. */
public interface CommandBuilder {

    List<String> command(AgentInvocation invocation);
}
