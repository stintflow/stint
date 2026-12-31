package io.stintflow.cli.contract;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.NullNode;

import io.stintflow.cli.simulate.Simulation;
import io.stintflow.core.expr.EvalScope;
import io.stintflow.core.expr.Expr;
import io.stintflow.core.expr.JqExpressionEvaluator;
import io.stintflow.core.expr.WorkflowDescriptor;

/**
 * Runs the examples and chains a contract declares over the in-memory chain, every task answered by a fixture
 * (SDD 4.10, RF2). The acceptance tests are listed and left to the harness of SDD 4.7.
 */
public final class ContractTests {

    public record Result(String kind, String name, String status, String message, int line) {
        boolean failed() {
            return status.equals("failed");
        }
    }

    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(10);

    private final Contract contract;
    private final List<Path> paths;
    private final Path fixtures;
    private final JqExpressionEvaluator jq = new JqExpressionEvaluator();

    private ContractTests(Contract contract, List<Path> paths) {
        this.contract = contract;
        this.paths = paths;
        Path home = Path.of(contract.file()).toAbsolutePath().getParent();
        this.fixtures = contract.tests().fixtures() == null ? null : home.resolve(contract.tests().fixtures());
    }

    /**
     * @param participant only the tests of this participant, or {@code null}
     * @param kind        {@code examples}, {@code chains} or {@code acceptance}, or {@code null} for all
     */
    public static List<Result> run(Contract contract, List<Path> paths, String participant, String kind) {
        return new ContractTests(contract, paths).run(participant, kind);
    }

    public static boolean ok(List<Result> results) {
        return results.stream().noneMatch(Result::failed);
    }

    private List<Result> run(String participant, String kind) {
        List<Result> results = new ArrayList<>();
        Contract.Tests tests = contract.tests();
        if (wants(kind, "example")) {
            tests.examples().stream().filter(e -> participant == null || e.participant().equals(participant))
                    .forEach(e -> results.add(example(e)));
        }
        if (wants(kind, "chain") && participant == null) {
            tests.chains().forEach(c -> results.add(chain(c)));
        }
        if (wants(kind, "acceptance")) {
            tests.acceptance().stream().filter(a -> participant == null || a.participant().equals(participant))
                    .forEach(a -> results.add(new Result("acceptance", a.participant(), "skipped",
                            "left to the harness: " + a.run(), a.line())));
        }
        return results;
    }

    private static boolean wants(String kind, String name) {
        return kind == null || kind.equals(name) || kind.equals(name + "s");
    }

    private JsonNode simulate(JsonNode given, Duration timeout) {
        Simulation.Trigger trigger = given.has("start")
                ? new Simulation.Trigger(given.get("start").asText(), given.get("input"), null)
                : new Simulation.Trigger(null, null, given);
        return Simulation.run(paths, trigger, fixtures, timeout);
    }

    private Result example(Contract.Tests.Example example) {
        String name = example.participant();
        JsonNode timeline = simulate(example.given(), DEFAULT_TIMEOUT);
        JsonNode instance = null;
        for (JsonNode candidate : timeline.get("instances")) {
            if (candidate.get("definition").asText().equals(example.participant())) {
                instance = candidate;
            }
        }
        if (instance == null) {
            return fail("example", name, example.line(), example.participant() + " did not run for " + example.givenFile());
        }
        if (!instance.get("status").asText().equals("COMPLETED")) {
            return fail("example", name, example.line(), example.participant() + " ended "
                    + instance.get("status").asText() + failures(timeline));
        }
        Contract.Fact published = published(example.participant(), timeline);
        JsonNode output = published == null ? instance.path("output") : fact(timeline, published.type());
        List<String> problems = new ArrayList<>();
        if (example.schema()) {
            if (published == null || published.schema() == null) {
                problems.add("schema: true, but " + example.participant() + " publishes no fact with a schema");
            } else {
                problems.addAll(SchemaSubset.validate(published.schema(), output, "$"));
            }
        }
        for (String assertion : example.jq()) {
            try {
                JsonNode result = jq.eval(Expr.jq(assertion), output, new EvalScope(NullNode.getInstance(), (WorkflowDescriptor) null));
                if (!result.isBoolean() || !result.asBoolean()) {
                    problems.add(assertion + " is " + result + " for " + output);
                }
            } catch (RuntimeException e) {
                problems.add(assertion + " cannot be evaluated: " + e.getMessage());
            }
        }
        return problems.isEmpty() ? new Result("example", name, "passed", "", example.line())
                : fail("example", name, example.line(), String.join("; ", problems));
    }

    private Result chain(Contract.Tests.Chain chain) {
        JsonNode timeline = simulate(chain.given(), chain.within());
        Set<String> facts = new TreeSet<>();
        timeline.get("steps").forEach(s -> {
            if (s.get("kind").asText().equals("fact")) {
                facts.add(s.get("name").asText());
            }
        });
        List<String> missing = chain.expect().stream().filter(t -> !facts.contains(t)).toList();
        if (!missing.isEmpty()) {
            return fail("chain", chain.givenFile(), chain.line(), String.join(", ", missing)
                    + " was not published within " + chain.within() + "; published: " + facts + failures(timeline));
        }
        return new Result("chain", chain.givenFile(), "passed", "", chain.line());
    }

    private Contract.Fact published(String participant, JsonNode timeline) {
        for (Contract.Fact fact : contract.publishes().values()) {
            if (fact.by().contains(participant) && fact(timeline, fact.type()) != null) {
                return fact;
            }
        }
        return null;
    }

    private static JsonNode fact(JsonNode timeline, String type) {
        for (JsonNode step : timeline.get("steps")) {
            if (step.get("kind").asText().equals("fact") && step.get("name").asText().equals(type)) {
                return step.get("data");
            }
        }
        return null;
    }

    private static String failures(JsonNode timeline) {
        List<String> notes = new ArrayList<>();
        timeline.get("missingFixtures").forEach(t -> notes.add("no fixture for task " + t.asText()));
        timeline.get("steps").forEach(s -> {
            if (s.has("error")) {
                notes.add(s.get("name").asText() + ": " + s.get("error").asText());
            }
        });
        return notes.isEmpty() ? "" : " (" + String.join("; ", notes) + ")";
    }

    private static Result fail(String kind, String name, int line, String message) {
        return new Result(kind, name, "failed", message, line);
    }
}
