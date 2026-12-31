package io.stintflow.cli.contract;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;

import io.stintflow.cli.analysis.Definitions;
import io.stintflow.cli.analysis.Diagnostic;

/** The contract against the definitions that are supposed to honour it (SDD 4.2, RF3). */
public final class ContractVerifier {

    /** A correlation that only walks the data of the event, the one form that can be checked against a schema. */
    private static final Pattern DATA_PATH = Pattern.compile("\\$\\{\\s*\\.data((?:\\.[A-Za-z_][A-Za-z0-9_]*)+)\\s*}");

    private final Contract contract;
    private final List<Diagnostic> found = new ArrayList<>();
    private boolean strict;

    private Cards cards = Cards.NOT_CHECKED;

    private ContractVerifier(Contract contract) {
        this.contract = contract;
    }

    public static List<Diagnostic> verify(Contract contract, Definitions definitions) {
        return verify(contract, definitions, false);
    }

    /** @param strict a participant without an example is an error, not a warning (SDD 4.10, RF3) */
    public static List<Diagnostic> verify(Contract contract, Definitions definitions, boolean strict) {
        return verify(contract, definitions, strict, Cards.NOT_CHECKED);
    }

    /**
     * What to ask of the Agent Card of each resident (SDD 4.8, RF7): fetching a card is a network call, so it happens only
     * when asked.
     *
     * @param signed the card must carry a signature
     */
    public record Cards(boolean check, boolean signed) {
        public static final Cards NOT_CHECKED = new Cards(false, false);
    }

    public static List<Diagnostic> verify(Contract contract, Definitions definitions, boolean strict, Cards cards) {
        ContractVerifier verifier = new ContractVerifier(contract);
        verifier.strict = strict;
        verifier.cards = cards;
        verifier.found.addAll(definitions.diagnostics());
        verifier.check(definitions);
        verifier.found.sort(Diagnostic.ORDER);
        return verifier.found;
    }

    private void check(Definitions definitions) {
        Map<String, Set<String>> emitted = new HashMap<>();
        Map<String, Set<String>> consumed = new HashMap<>();
        Set<String> ids = new HashSet<>();
        for (Definitions.Definition definition : definitions.loaded()) {
            ids.add(definition.id());
            for (Definitions.Event event : definition.events()) {
                if (event.type() == null) {
                    continue;
                }
                boolean emit = event.use() == Definitions.Use.EMIT;
                (emit ? emitted : consumed).computeIfAbsent(event.type(), k -> new HashSet<>()).add(definition.id());
                Contract.Fact fact = (emit ? contract.publishes() : contract.consumes()).get(event.type());
                if (fact == null) {
                    add(emit ? "unpublished-type" : "undeclared-consume", Diagnostic.Severity.ERROR, event.file(),
                            event.line(), event.column(), event.type() + " is not in the contract's "
                                    + (emit ? "publishes" : "consumes"));
                } else {
                    correlations(event, fact);
                }
            }
            declaredSchemas(definition);
            if (!contract.participants().containsKey(definition.id())) {
                add("missing-participant", Diagnostic.Severity.WARNING, definition.file(), 1, 1,
                        definition.id() + " is not a participant of the contract");
            }
        }
        for (Contract.Fact fact : contract.publishes().values()) {
            if (!emitted.containsKey(fact.type()) && !hasNonWorkflowProducer(fact)) {
                atContract("unemitted-type", Diagnostic.Severity.ERROR, "publishes " + fact.type(),
                        "no definition emits " + fact.type());
            }
            listed(fact, "publishes", emitted, "producer");
        }
        for (Contract.Fact fact : contract.consumes().values()) {
            if (!consumed.containsKey(fact.type())) {
                atContract("unused-consume", Diagnostic.Severity.WARNING, "consumes " + fact.type(),
                        "no definition consumes " + fact.type());
            }
            listed(fact, "consumes", consumed, "consumer");
        }
        tests();
        tools();
        launches();
        harnesses();
        residents();
        humanPoints();
        orchestration(definitions);
        contract.participants().forEach((id, kind) -> {
            if (kind.equals("workflow") && !ids.contains(id)) {
                atContract("unknown-participant", Diagnostic.Severity.ERROR, "participant " + id,
                        "there is no definition " + id);
            }
        });
    }

    /** SDD 4.10, RF3: a participant says how it is tested, and a test asserts only what the schema promises. */
    private void tests() {
        Contract.Tests tests = contract.tests();
        contract.participants().forEach((id, kind) -> {
            boolean example = tests.examples().stream().anyMatch(e -> e.participant().equals(id));
            boolean acceptance = tests.acceptance().stream().anyMatch(a -> a.participant().equals(id));
            if (kind.equals("agent")) {
                if (!example && !acceptance) {
                    atContract("agent-without-tests", Diagnostic.Severity.ERROR, "participant " + id,
                            "the agent " + id + " has neither an example nor an acceptance test");
                }
            } else if (!example) {
                atContract("participant-without-example", strict ? Diagnostic.Severity.ERROR : Diagnostic.Severity.WARNING,
                        "participant " + id, id + " has no example");
            }
        });
        for (Contract.Tests.Example example : tests.examples()) {
            if (!contract.participants().containsKey(example.participant())) {
                add("test-unknown-participant", Diagnostic.Severity.ERROR, contract.file(), example.line(), 1,
                        example.participant() + " is not a participant of the contract");
                continue;
            }
            Contract.Fact fact = contract.publishes().values().stream()
                    .filter(f -> f.by().contains(example.participant()) && f.schema() != null).findFirst().orElse(null);
            if (fact != null) {
                example.jq().forEach(assertion -> outsideSchema(example, fact, assertion));
            }
        }
        for (Contract.Tests.Acceptance acceptance : tests.acceptance()) {
            if (!contract.participants().containsKey(acceptance.participant())) {
                add("test-unknown-participant", Diagnostic.Severity.ERROR, contract.file(), acceptance.line(), 1,
                        acceptance.participant() + " is not a participant of the contract");
            }
        }
    }

    /** SDD 4.6: what stays up needs a ceiling, and prewarming only applies to what starts per invoke. */
    private void launches() {
        contract.launch().forEach((id, launch) -> {
            String key = "participant " + id;
            if (launch.activation() != io.stintflow.spi.launch.Activation.LAZY && launch.budget() == 0) {
                atContract("activation-without-budget", Diagnostic.Severity.WARNING, key,
                        id + " stays up (" + launch.activation().name().toLowerCase() + ") with no budget");
            }
            if (launch.prewarm() && launch.activation() != io.stintflow.spi.launch.Activation.LAZY) {
                atContract("prewarm-without-lazy", Diagnostic.Severity.WARNING, key,
                        "prewarm: next only applies to a lazy participant, and " + id + " is "
                                + launch.activation().name().toLowerCase());
            }
        });
    }

    /** SDD S.19, RF3, CA4: a point where a person decides says how long it waits and what happens when nobody answers. */
    private void humanPoints() {
        contract.humanPoints().forEach((id, points) -> points.forEach(point -> {
            String key = "participant " + id;
            if (point.timeout() == null) {
                atContract("human-point-without-timeout", Diagnostic.Severity.ERROR, key,
                        "the human point " + point.id() + " of " + id + " does not say how long it waits");
            }
            if (point.onTimeout() == null) {
                atContract("human-point-without-exit", Diagnostic.Severity.ERROR, key, "the human point " + point.id() + " of "
                        + id + " does not say what happens when nobody answers (deny, escalate or abort)");
            }
        }));
    }

    /** SDD 4.8: a resident keeps to its types, takes data up to a ceiling, and — when asked — its card says what the contract says. */
    private void residents() {
        contract.residents().forEach((id, resident) -> {
            String key = "participant " + id;
            if (!"resident".equals(contract.participants().get(id))) {
                atContract("resident-block-outside-resident", Diagnostic.Severity.ERROR, key,
                        id + " is not a resident: protocol, card, skill, consumes, produces and ceiling belong to one");
                return;
            }
            Contract.Fact produced = contract.publishes().get(resident.produces());
            if (produced == null || !produced.by().contains(id)) {
                atContract("resident-produces-undeclared", Diagnostic.Severity.ERROR, key, "resident " + id + " produces "
                        + resident.produces() + ", which the contract does not publish with " + id + " as producer");
            }
            if (!contract.consumes().containsKey(resident.consumes())) {
                atContract("resident-consumes-undeclared", Diagnostic.Severity.ERROR, key,
                        "resident " + id + " consumes " + resident.consumes() + ", which the contract does not declare");
            }
            if (resident.ceiling() == null) {
                atContract("resident-without-ceiling", Diagnostic.Severity.WARNING, key,
                        "resident " + id + " declares no ceiling, so it would take data of any level");
            }
            if (cards.check()) {
                card(id, resident, key);
            }
        });
    }

    private void card(String id, Contract.Resident resident, String key) {
        com.fasterxml.jackson.databind.JsonNode card;
        try {
            card = new io.stintflow.a2a.A2aClient().card(java.net.URI.create(resident.card()));
        } catch (RuntimeException e) {
            atContract("card-unreachable", Diagnostic.Severity.ERROR, key,
                    "the card of " + id + " cannot be fetched: " + e.getMessage());
            return;
        }
        io.stintflow.a2a.AgentCardCheck.problems(card, resident.skill(), cards.signed())
                .forEach(p -> atContract(p.rule(), Diagnostic.Severity.ERROR, key, "resident " + id + ": " + p.message()));
    }

    /** SDD 4.7: a harness belongs to an agent, runs on a runtime the engine knows, and has a schema to validate against. */
    private void harnesses() {
        contract.harness().forEach((id, harness) -> {
            String key = "participant " + id;
            if (!"agent".equals(contract.participants().get(id))) {
                atContract("harness-outside-agent", Diagnostic.Severity.ERROR, key,
                        id + " is not an agent: only an agent has a harness");
                return;
            }
            for (String runtime : harness.runtimes()) {
                if (!Contract.Harness.RUNTIMES.contains(runtime)) {
                    atContract("unknown-runtime", Diagnostic.Severity.ERROR, key, runtime + " is not a runtime of the harness ("
                            + String.join(", ", Contract.Harness.RUNTIMES) + ")");
                }
            }
            if (harness.ceiling() == null) {
                atContract("agent-without-ceiling", Diagnostic.Severity.WARNING, key,
                        id + " declares no ceiling, so it would take data of any level");
            }
            contract.publishes().values().stream().filter(f -> f.by().contains(id) && f.schema() == null)
                    .forEach(f -> atContract("agent-output-without-schema", Diagnostic.Severity.ERROR, key,
                            id + " produces " + f.type() + " with no schema, so the harness has nothing to validate it against"));
        });
    }

    /** SDD 4.9: subagents, fan-out and escalation against the parent, the workflow and the participants. */
    private void orchestration(Definitions definitions) {
        Contract.Orchestration o = contract.orchestration();
        o.subagents().forEach((id, list) -> {
            String key = "participant " + id;
            if (!"agent".equals(contract.participants().get(id))) {
                atContract("subagents-outside-agent", Diagnostic.Severity.ERROR, key, id + " is not an agent: only an agent has subagents");
                return;
            }
            List<String> parentTools = contract.tools().getOrDefault(id, Contract.Tools.NONE).inline();
            Contract.Harness parent = contract.harness().get(id);
            io.stintflow.spi.Sensitivity parentCeiling = parent == null || parent.ceiling() == null
                    ? io.stintflow.spi.Sensitivity.RESTRICTED : parent.ceiling();
            long spent = 0;
            for (Contract.Subagent sub : list) {
                for (String tool : sub.tools()) {
                    if (parentTools.stream().noneMatch(p -> covers(p, tool))) {
                        atContract("subagent-tool-outside-parent", Diagnostic.Severity.ERROR, key,
                                sub.id() + " has " + tool + ", which " + id + " does not have");
                    }
                }
                if (sub.ceiling() != null && sub.ceiling().compareTo(parentCeiling) > 0) {
                    atContract("subagent-ceiling-above-parent", Diagnostic.Severity.ERROR, key, sub.id() + " has a ceiling ("
                            + sub.ceiling().wireName() + ") above its parent's (" + parentCeiling.wireName() + ")");
                }
                if (sub.nested()) {
                    atContract("subagent-depth", Diagnostic.Severity.ERROR, key,
                            sub.id() + " declares subagents of its own: the depth is 1");
                }
                if (sub.schema() == null) {
                    atContract("subagent-output-without-schema", Diagnostic.Severity.ERROR, key,
                            sub.id() + " has no produces.schema to validate its answer against");
                }
                spent += sub.budget();
            }
            if (parent != null && parent.budget() > 0 && spent > parent.budget()) {
                atContract("subagent-budget-over-parent", Diagnostic.Severity.ERROR, key,
                        "the subagents' budgets add up to " + spent + ", above the " + parent.budget() + " of " + id);
            }
        });
        o.fanout().forEach((id, fanout) -> {
            String key = "participant " + id;
            Definitions.Definition definition = definitions.loaded().stream().filter(d -> d.id().equals(id)).findFirst()
                    .orElse(null);
            if (definition == null) {
                atContract("fanout-unchecked", Diagnostic.Severity.WARNING, key,
                        "no definition " + id + " to check the fanout against");
                return;
            }
            int actual = definition.concurrency() == null ? 1 : definition.concurrency();
            String join = definition.join() == null ? "all" : definition.join();
            if (actual != fanout.concurrency() || !join.equals(fanout.join())) {
                atContract("fanout-mismatch", Diagnostic.Severity.ERROR, key, "the contract says concurrency "
                        + fanout.concurrency() + " and join " + fanout.join() + ", the workflow says " + actual + " and " + join);
            }
        });
        o.escalation().forEach((id, escalation) -> {
            if (!contract.participants().containsKey(escalation.to()) || escalation.to().equals(id)) {
                atContract("escalation-unknown-target", Diagnostic.Severity.ERROR, "participant " + id,
                        id + " escalates to " + escalation.to() + ", which is not another participant of the contract");
            }
        });
    }

    /** Holding {@code parent} is enough to hand {@code child} on (the same rule as the harness's {@code ToolSpec.covers}). */
    private static boolean covers(String parent, String child) {
        if (parent.equals(child)) {
            return true;
        }
        if (parent.startsWith("write(") && child.startsWith("write(")) {
            String p = parent.substring(6, parent.length() - 1);
            return p.endsWith("**") && child.substring(6, child.length() - 1).startsWith(p.substring(0, p.length() - 2));
        }
        if (parent.startsWith("shell(") && child.startsWith("shell(")) {
            return child.substring(6, child.length() - 1).startsWith(parent.substring(6, parent.length() - 1));
        }
        return false;
    }

    private static final Pattern TOOL = Pattern.compile("read|(write|shell|url)\\(.+\\)|mcp:.+");
    private static final List<String> EXTERNAL = List.of("git push", "curl", "wget", "gh ", "aws ", "kubectl", "scp",
            "ssh", "docker push", "npm publish", "mvn deploy");

    /** SDD 4.5, RF4: the tools a participant declares, against what it produces and what the engine should run. */
    private void tools() {
        Set<String> tasks = new HashSet<>();
        contract.tools().forEach((id, tools) -> {
            tasks.addAll(tools.tasks());
            String kind = contract.participants().get(id);
            String key = "participant " + id;
            if (!tools.inline().isEmpty() && "workflow".equals(kind)) {
                atContract("inline-tool-outside-agent", Diagnostic.Severity.ERROR, key,
                        id + " is a workflow: its tools are steps, so declare them under tasks");
            }
            boolean produces = contract.publishes().values().stream().anyMatch(f -> f.by().contains(id));
            boolean effect = false;
            boolean wide = false;
            for (String tool : tools.inline()) {
                if (!TOOL.matcher(tool).matches()) {
                    atContract("tool-unknown", Diagnostic.Severity.ERROR, key, tool + " is not a tool of the vocabulary "
                            + "(read, write(glob), shell(prefix), url(pattern), mcp: name)");
                    continue;
                }
                String argument = tool.contains("(") ? tool.substring(tool.indexOf('(') + 1, tool.length() - 1) : "";
                effect |= !tool.equals("read") && !tool.startsWith("mcp:");
                wide |= argument.equals("**") || argument.equals("*");
                if (tool.startsWith("shell(") && EXTERNAL.stream().anyMatch(argument::startsWith)) {
                    atContract("inline-tool-external-effect", Diagnostic.Severity.WARNING, key,
                            tool + " has an effect outside the participant: make it a task of the engine");
                }
            }
            if (wide || effect && !produces) {
                atContract("tools-wider-than-produces", Diagnostic.Severity.WARNING, key,
                        id + " declares " + (wide ? "a tool with no limit" : "tools that write or act")
                                + (produces ? "" : " but publishes no fact")
                                + ": narrow them to what it produces");
            }
        });
        contract.scopes().keySet().forEach(task -> {
            if (!tasks.contains(task)) {
                atContract("scope-without-task", Diagnostic.Severity.ERROR, "scope " + task,
                        "the scope " + task + " belongs to no participant's tasks");
            }
        });
    }

    private static final Pattern STRING = Pattern.compile("\"(?:[^\"\\\\]|\\\\.)*\"");
    private static final Pattern FIELDS = Pattern.compile("(?<![\\w\\])\"'])((?:\\.[A-Za-z_]\\w*)+)");

    private void outsideSchema(Contract.Tests.Example example, Contract.Fact fact, String assertion) {
        Matcher fields = FIELDS.matcher(STRING.matcher(assertion).replaceAll("\"\""));
        while (fields.find()) {
            JsonNode schema = fact.schema();
            for (String property : fields.group(1).substring(1).split("\\.")) {
                if (!schema.path("type").asText("object").equals("object")) {
                    break;
                }
                schema = schema.path("properties").path(property);
                if (schema.isMissingNode()) {
                    add("assertion-outside-schema", Diagnostic.Severity.ERROR, contract.file(), example.line(), 1,
                            assertion + " reads " + fields.group(1) + ", which is not in the schema of " + fact.type());
                    break;
                }
            }
        }
    }

    /** An agent or a resident publishes its fact on its own: no definition emits it, and that is not a mistake (SDD 4.7, 4.8). */
    private boolean hasNonWorkflowProducer(Contract.Fact fact) {
        return fact.by().stream().anyMatch(p -> contract.participants().containsKey(p) && !"workflow".equals(contract.participants().get(p)));
    }

    private void listed(Contract.Fact fact, String side, Map<String, Set<String>> actual, String role) {
        for (String definition : fact.by()) {
            if (!"workflow".equals(contract.participants().get(definition)) && contract.participants().containsKey(definition)) {
                continue; // an agent or a resident has no definition to be found in (SDD 4.7, 4.8)
            }
            if (!actual.getOrDefault(fact.type(), Set.of()).contains(definition)) {
                atContract("wrong-" + role, Diagnostic.Severity.ERROR, side + " " + fact.type(),
                        definition + " is not a " + role + " of " + fact.type());
            }
        }
    }

    private void correlations(Definitions.Event event, Contract.Fact fact) {
        if (fact.schema() == null) {
            return;
        }
        for (Definitions.Correlation correlation : event.correlations()) {
            Matcher path = DATA_PATH.matcher(correlation.from().trim());
            if (!path.matches()) {
                if (correlation.from().contains(".data")) {
                    add("correlation-unchecked", Diagnostic.Severity.WARNING, event.file(), correlation.line(),
                            correlation.column(), "only a plain .data path is checked against the schema");
                }
                continue;
            }
            JsonNode schema = fact.schema();
            for (String property : path.group(1).substring(1).split("\\.")) {
                schema = schema.path("properties").path(property);
                if (schema.isMissingNode()) {
                    add("correlation-outside-schema", Diagnostic.Severity.ERROR, event.file(), correlation.line(),
                            correlation.column(), ".data" + path.group(1) + " is not in the schema of " + event.type());
                    break;
                }
            }
        }
    }

    /** SDD 4.2, RF2: a definition may declare the schema too; the two must say the same. */
    private void declaredSchemas(Definitions.Definition definition) {
        definition.schemas().forEach((type, reference) -> {
            Contract.Fact fact = contract.publishes().getOrDefault(type, contract.consumes().get(type));
            Path file = Path.of(definition.file()).toAbsolutePath().getParent().resolve(reference);
            String problem = null;
            try {
                if (fact == null || fact.schema() == null) {
                    problem = "the contract has no schema for " + type;
                } else if (!new YAMLMapper().readTree(Files.readAllBytes(file)).equals(fact.schema())) {
                    problem = reference + " differs from the contract's schema of " + type;
                }
            } catch (IOException e) {
                problem = reference + " cannot be read";
            }
            if (problem != null) {
                add("schema-differs", Diagnostic.Severity.ERROR, definition.file(), 1, 1, problem);
            }
        });
    }

    private void atContract(String rule, Diagnostic.Severity severity, String key, String message) {
        add(rule, severity, contract.file(), contract.lines().getOrDefault(key, 1), 1, message);
    }

    private void add(String rule, Diagnostic.Severity severity, String file, int line, int column, String message) {
        found.add(new Diagnostic(rule, severity, file, line, column, message));
    }
}
