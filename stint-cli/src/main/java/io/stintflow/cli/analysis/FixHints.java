package io.stintflow.cli.analysis;

import java.util.Map;

/** One short sentence per rule on what to do about it (SDD 4.3, RF2), so an agent does not have to guess. */
public final class FixHints {

    private static final Map<String, String> HINTS = Map.ofEntries(
            Map.entry("emit-without-consumer", "Add a definition that listens to the fact, or list the type with --external "
                    + "if code outside these files consumes it."),
            Map.entry("listen-without-producer", "Add the emit that publishes this type, or list the type with --external "
                    + "if it is published from outside these files."),
            Map.entry("start-without-producer", "Add the emit that publishes this type, or list the type with --external."),
            Map.entry("reserved-type", "Rename the type: the prefixes io.stintflow.task., timer, schedule, instance and "
                    + "review belong to the engine."),
            Map.entry("event-cycle", "Break the loop, or confirm it ends: a definition that republishes what starts it "
                    + "runs forever."),
            Map.entry("dynamic-emit-type", "Write the type literally so the contract can promise it."),
            Map.entry("duplicate-definition", "Give each definition its own namespace, name and version."),
            Map.entry("unpublished-type", "Add the type to the contract's publishes, or stop emitting it."),
            Map.entry("unemitted-type", "Remove the type from publishes, or add the definition that emits it."),
            Map.entry("undeclared-consume", "Add the type to the contract's consumes, or stop listening to it."),
            Map.entry("unused-consume", "Remove the type from consumes, or add the definition that listens to it."),
            Map.entry("wrong-producer", "Fix producedBy so it names a definition that emits the type."),
            Map.entry("wrong-consumer", "Fix consumedBy so it names a definition that listens to the type."),
            Map.entry("unknown-participant", "Add the definition, or remove the participant from the contract."),
            Map.entry("missing-participant", "Add the definition to the contract's participants."),
            Map.entry("correlation-outside-schema", "Correlate on a property the schema declares, or add it to the schema."),
            Map.entry("correlation-unchecked", "Use a plain .data path in correlate.from so it can be checked."),
            Map.entry("schema-differs", "Make the definition's schema file say what the contract's says."),
            Map.entry("participant-without-example", "Add an example for the participant under tests.examples."),
            Map.entry("agent-without-tests", "Add an example or an acceptance test for the agent: write the failing test first."),
            Map.entry("assertion-outside-schema", "Assert only on fields the fact's schema declares, or add the field to it."),
            Map.entry("test-unknown-participant", "Name a participant the contract declares."),
            Map.entry("tool-unknown", "Use one of read, write(glob), shell(prefix), url(pattern) or mcp: name."),
            Map.entry("inline-tool-outside-agent", "Move the tool to tasks: a workflow runs steps, not inline tools."),
            Map.entry("scope-without-task", "Add the task to a participant's tools.tasks, or remove the scope."),
            Map.entry("tools-wider-than-produces", "Narrow the globs and prefixes to what the participant produces."),
            Map.entry("inline-tool-external-effect", "Move it to tools.tasks so the engine runs it with retry, "
                    + "approval and compensation."),
            Map.entry("activation-without-budget", "Add a budget: how many of the participant may run at once."),
            Map.entry("prewarm-without-lazy", "Remove prewarm, or make the participant lazy."),
            Map.entry("unknown-runtime", "Use one of claude-code, codex, copilot, opencode, openai-compatible."),
            Map.entry("resident-block-outside-resident", "Make the participant a resident, or remove the A2A keys from it."),
            Map.entry("resident-produces-undeclared", "Publish the type with the resident as its producer."),
            Map.entry("resident-consumes-undeclared", "Declare the type in consumes."),
            Map.entry("resident-without-ceiling", "Declare the highest level of data the resident may receive."),
            Map.entry("card-unreachable", "Check the card URL and that the resident is up."),
            Map.entry("card-protocol-unsupported", "Use a resident that speaks A2A 1.x."),
            Map.entry("card-skill-missing", "Name a skill the card lists, or add it to the resident."),
            Map.entry("card-unsigned", "Have the resident sign its card, or drop --require-signed-cards."),
            Map.entry("human-point-without-timeout", "Add timeout, an ISO-8601 duration like PT30M."),
            Map.entry("human-point-without-exit", "Add onTimeout: deny, escalate or abort."),
            Map.entry("harness-outside-agent", "Make the participant an agent, or move the harness to one."),
            Map.entry("agent-output-without-schema", "Add a schema to the fact the agent produces."),
            Map.entry("agent-without-ceiling", "Add ceiling: the highest level of data the agent may receive."),
            Map.entry("subagent-tool-outside-parent", "Give the subagent only tools its parent has, or add the tool to the parent."),
            Map.entry("subagent-ceiling-above-parent", "Lower the subagent's ceiling to the parent's or below."),
            Map.entry("subagent-depth", "Remove the nested subagents: the depth is 1."),
            Map.entry("subagent-budget-over-parent", "Make the subagents' budgets add up to no more than the parent's."),
            Map.entry("subagent-output-without-schema", "Add produces: {schema: file} to the subagent."),
            Map.entry("subagents-outside-agent", "Make the participant an agent, or move the subagents to one."),
            Map.entry("fanout-mismatch", "Make x-stint-concurrency and x-stint-join in the workflow equal the contract's fanout."),
            Map.entry("fanout-unchecked", "Declare the fanout on the workflow participant that owns the for, so it can be checked."),
            Map.entry("escalation-unknown-target", "Escalate to another participant declared in the contract."),
            Map.entry("invalid-contract", "Fix the key the message names; a contract that does not load is refused whole."));

    private FixHints() {
    }

    public static String of(String rule) {
        return HINTS.getOrDefault(rule, "Read the message, fix the definition at the line shown, and run stint lint again.");
    }
}
