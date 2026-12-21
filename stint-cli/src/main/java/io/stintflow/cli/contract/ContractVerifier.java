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

    private ContractVerifier(Contract contract) {
        this.contract = contract;
    }

    public static List<Diagnostic> verify(Contract contract, Definitions definitions) {
        ContractVerifier verifier = new ContractVerifier(contract);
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
            if (!emitted.containsKey(fact.type())) {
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
        contract.participants().forEach((id, kind) -> {
            if (kind.equals("workflow") && !ids.contains(id)) {
                atContract("unknown-participant", Diagnostic.Severity.ERROR, "participant " + id,
                        "there is no definition " + id);
            }
        });
    }

    private void listed(Contract.Fact fact, String side, Map<String, Set<String>> actual, String role) {
        for (String definition : fact.by()) {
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
