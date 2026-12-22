package io.stintflow.cli.contract;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * What changed between two versions of a contract (SDD 4.2, RF4). The same edit breaks or not according to the side:
 * on a published fact the domain promises the shape to others; on a consumed one it demands it of them.
 */
public final class ContractDiff {

    public enum Kind {
        BREAKING, COMPATIBLE,
        /** A test went away or got weaker: the shape is intact, but someone has to say it was meant (SDD 4.10, RF6). */
        REVIEW
    }

    public record Change(Kind kind, String path, String message) {
    }

    private final List<Change> changes = new ArrayList<>();

    private ContractDiff() {
    }

    public static List<Change> between(Contract before, Contract after) {
        ContractDiff diff = new ContractDiff();
        if (!before.domain().equals(after.domain())) {
            diff.add(true, "$.domain", "the domain was renamed");
        }
        diff.facts(before.publishes(), after.publishes(), "publishes", true);
        diff.facts(before.consumes(), after.consumes(), "consumes", false);
        diff.tests(before.tests(), after.tests());
        diff.tools(before, after);
        diff.launch(before, after);
        diff.harness(before, after);
        diff.orchestration(before, after);
        diff.residents(before, after);
        diff.humanPoints(before, after);
        return diff.changes;
    }

    private void add(boolean breaking, String path, String message) {
        changes.add(new Change(breaking ? Kind.BREAKING : Kind.COMPATIBLE, path, message));
    }

    private void review(String path, String message) {
        changes.add(new Change(Kind.REVIEW, path, message));
    }

    /** SDD 4.6: keeping more of a participant up costs money, so a bigger budget or a warmer activation is reviewed. */
    private void launch(Contract before, Contract after) {
        after.launch().forEach((id, now) -> {
            Contract.Launch old = before.launch().getOrDefault(id,
                    new Contract.Launch(io.stintflow.spi.launch.Activation.LAZY, 0, false));
            String path = "participants." + id + ".launch";
            if (now.activation().compareTo(old.activation()) > 0) {
                review(path, "the activation went from " + old.activation().name().toLowerCase() + " to "
                        + now.activation().name().toLowerCase());
            }
            if (old.budget() > 0 && now.budget() > old.budget() || old.budget() == 0 && now.budget() > 0
                    && now.activation() != io.stintflow.spi.launch.Activation.LAZY) {
                review(path, "the budget went from " + old.budget() + " to " + now.budget());
            }
        });
    }

    /** SDD 4.9: more helpers, more calls, more budget, a wider ceiling, more concurrency or an escalation that costs more is reviewed. */
    private void orchestration(Contract before, Contract after) {
        after.orchestration().subagents().forEach((id, list) -> {
            List<Contract.Subagent> old = before.orchestration().subagents().getOrDefault(id, List.of());
            String path = "participants." + id + ".subagents";
            for (Contract.Subagent now : list) {
                Contract.Subagent was = old.stream().filter(s -> s.id().equals(now.id())).findFirst().orElse(null);
                if (was == null) {
                    review(path, "the subagent " + now.id() + " was added");
                    continue;
                }
                if (now.maxCalls() > was.maxCalls()) {
                    review(path, now.id() + " may now be called " + now.maxCalls() + " times, not " + was.maxCalls());
                }
                if (now.budget() > was.budget()) {
                    review(path, "the budget of " + now.id() + " went from " + was.budget() + " to " + now.budget());
                }
                if (!now.runtime().equals(was.runtime())) {
                    review(path, "the runtime of " + now.id() + " changed to " + now.runtime());
                }
                io.stintflow.spi.Sensitivity from = was.ceiling() == null ? io.stintflow.spi.Sensitivity.INTERNAL : was.ceiling();
                io.stintflow.spi.Sensitivity to = now.ceiling() == null ? io.stintflow.spi.Sensitivity.INTERNAL : now.ceiling();
                if (to.compareTo(from) > 0) {
                    review(path, "the ceiling of " + now.id() + " went from " + from.wireName() + " to " + to.wireName());
                }
                now.tools().stream().filter(t -> !was.tools().contains(t))
                        .forEach(t -> review(path, now.id() + " got the tool " + t));
            }
        });
        after.orchestration().fanout().forEach((id, now) -> {
            Contract.Fanout was = before.orchestration().fanout().get(id);
            if (was == null || now.concurrency() > was.concurrency()) {
                review("participants." + id + ".fanout", "the concurrency is now " + now.concurrency());
            }
        });
        after.orchestration().escalation().forEach((id, now) -> {
            Contract.Escalation was = before.orchestration().escalation().get(id);
            String path = "participants." + id + ".escalation";
            if (was == null) {
                review(path, "an escalation to " + now.to() + " was added");
            } else {
                if (now.maxCalls() > was.maxCalls()) {
                    review(path, "the consultant may now be called " + now.maxCalls() + " times, not " + was.maxCalls());
                }
                if (!now.to().equals(was.to())) {
                    review(path, "the consultant changed to " + now.to());
                }
                if (was.checkpoint() != null && now.checkpoint() == null) {
                    review(path, "the checkpoint " + was.checkpoint() + " was removed");
                }
            }
        });
    }

    /** SDD S.19: a human point that goes away, or waits longer before its way out, is reviewed. */
    private void humanPoints(Contract before, Contract after) {
        before.humanPoints().forEach((id, old) -> old.forEach(was -> {
            Contract.HumanPoint now = after.humanPoints().getOrDefault(id, List.of()).stream()
                    .filter(p -> p.id().equals(was.id())).findFirst().orElse(null);
            String path = "participants." + id + ".humanPoints." + was.id();
            if (now == null) {
                review(path, "the human point was removed");
            } else if (was.timeout() != null && (now.timeout() == null || now.timeout().compareTo(was.timeout()) > 0)) {
                review(path, "the wait went from " + was.timeout() + " to " + now.timeout());
            }
        }));
    }

    /** SDD 4.8: a resident that is somewhere else, does something else or may take data of a higher level is reviewed. */
    private void residents(Contract before, Contract after) {
        after.residents().forEach((id, now) -> {
            Contract.Resident old = before.residents().get(id);
            String path = "participants." + id;
            if (old == null) {
                review(path, "the resident was declared");
                return;
            }
            if (!java.util.Objects.equals(old.card(), now.card())) {
                review(path + ".card", "the card moved");
            }
            if (!java.util.Objects.equals(old.skill(), now.skill())) {
                review(path + ".skill", "the skill changed");
            }
            io.stintflow.spi.Sensitivity from = old.ceiling() == null ? io.stintflow.spi.Sensitivity.RESTRICTED : old.ceiling();
            io.stintflow.spi.Sensitivity to = now.ceiling() == null ? io.stintflow.spi.Sensitivity.RESTRICTED : now.ceiling();
            if (to.compareTo(from) > 0) {
                review(path + ".ceiling", "the ceiling went from " + from.wireName() + " to " + to.wireName());
            }
        });
    }

    /** SDD 4.7: an agent that can run on more runtimes, take data of a higher level or reach the network is reviewed. */
    private void harness(Contract before, Contract after) {
        after.harness().forEach((id, now) -> {
            Contract.Harness old = before.harness().get(id);
            String path = "participants." + id + ".harness";
            if (old == null) {
                review(path, "the harness was declared");
                return;
            }
            now.runtimes().stream().filter(r -> !old.runtimes().contains(r))
                    .forEach(r -> review(path, "the runtime " + r + " was added"));
            io.stintflow.spi.Sensitivity from = old.ceiling() == null ? io.stintflow.spi.Sensitivity.RESTRICTED : old.ceiling();
            io.stintflow.spi.Sensitivity to = now.ceiling() == null ? io.stintflow.spi.Sensitivity.RESTRICTED : now.ceiling();
            if (to.compareTo(from) > 0) {
                review(path, "the ceiling went from " + from.wireName() + " to " + to.wireName());
            }
            if (old.network().equals("none") && now.network().equals("open")) {
                review(path, "the network was opened");
            }
        });
    }

    /** SDD 4.5: a participant that can do more, or a task whose scope changed, needs a reviewer; doing less does not. */
    private void tools(Contract before, Contract after) {
        after.tools().forEach((id, now) -> {
            Contract.Tools old = before.tools().getOrDefault(id, Contract.Tools.NONE);
            now.inline().stream().filter(t -> !old.inline().contains(t))
                    .forEach(t -> review("participants." + id + ".tools", "the inline tool " + t + " was added"));
            now.tasks().stream().filter(t -> !old.tasks().contains(t))
                    .forEach(t -> review("participants." + id + ".tools", "the task " + t + " was added"));
        });
        after.scopes().forEach((task, scope) -> {
            JsonNode old = before.scopes().get(task);
            if (old == null) {
                review("scopes." + task, "the scope is new");
            } else if (!old.equals(scope)) {
                review("scopes." + task, "the scope changed");
            }
        });
    }

    /** Removing a test, or loosening what it asserts, needs a reviewer; adding one never does. */
    private void tests(Contract.Tests before, Contract.Tests after) {
        for (Contract.Tests.Example old : before.examples()) {
            String path = "tests.examples." + old.participant();
            Contract.Tests.Example now = after.examples().stream()
                    .filter(e -> e.participant().equals(old.participant()) && e.given().equals(old.given()))
                    .findFirst().orElse(null);
            if (now == null) {
                review(path, "the example for " + old.givenFile() + " was removed");
            } else {
                if (old.schema() && !now.schema()) {
                    review(path, "the schema check was dropped");
                }
                old.jq().stream().filter(a -> !now.jq().contains(a))
                        .forEach(a -> review(path, "the assertion " + a + " was dropped"));
            }
        }
        for (Contract.Tests.Chain old : before.chains()) {
            String path = "tests.chains." + old.givenFile();
            Contract.Tests.Chain now = after.chains().stream().filter(c -> c.given().equals(old.given())).findFirst()
                    .orElse(null);
            if (now == null) {
                review(path, "the chain was removed");
            } else {
                old.expect().stream().filter(t -> !now.expect().contains(t))
                        .forEach(t -> review(path, "the expectation of " + t + " was dropped"));
                if (now.within().compareTo(old.within()) > 0) {
                    review(path, "the chain may now take " + now.within() + " instead of " + old.within());
                }
            }
        }
        for (Contract.Tests.Acceptance old : before.acceptance()) {
            Contract.Tests.Acceptance now = after.acceptance().stream()
                    .filter(a -> a.participant().equals(old.participant()) && a.run().equals(old.run())).findFirst()
                    .orElse(null);
            String path = "tests.acceptance." + old.participant();
            if (now == null) {
                review(path, "the acceptance test was removed or changed");
            } else if (old.tdd().equals("required") && !now.tdd().equals("required")) {
                review(path, "red before green is no longer required");
            }
        }
    }

    private void facts(Map<String, Contract.Fact> before, Map<String, Contract.Fact> after, String side,
            boolean published) {
        for (String type : union(before.keySet(), after.keySet())) {
            String path = side + "." + type;
            if (!after.containsKey(type)) {
                add(published, path, "the fact was removed");
            } else if (!before.containsKey(type)) {
                add(false, path, "the fact is new");
            } else {
                schema(before.get(type).schema(), after.get(type).schema(), path, published);
            }
        }
    }

    private void schema(JsonNode before, JsonNode after, String path, boolean published) {
        if (before == null || after == null) {
            if (before != null) {
                add(published, path, "the schema was removed");
            } else if (after != null) {
                add(!published, path, "a schema was added");
            }
            return;
        }
        if (!before.path("type").equals(after.path("type"))) {
            add(true, path, "the type changed from " + before.path("type") + " to " + after.path("type"));
            return;
        }
        enums(before, after, path, published);
        Set<String> was = names(before.path("properties"));
        Set<String> is = names(after.path("properties"));
        for (String name : union(was, is)) {
            String at = path + "." + name;
            if (!is.contains(name)) {
                add(published, at, "the property was removed");
            } else if (!was.contains(name)) {
                add(false, at, "the property is new");
            } else {
                schema(before.path("properties").get(name), after.path("properties").get(name), at, published);
            }
        }
        Set<String> required = values(before.path("required"));
        Set<String> nowRequired = values(after.path("required"));
        for (String name : union(required, nowRequired)) {
            if (!required.contains(name)) {
                add(!published, path + "." + name, "the property became required");
            } else if (!nowRequired.contains(name)) {
                add(published, path + "." + name, "the property is no longer required");
            }
        }
        if (before.has("items") || after.has("items")) {
            schema(before.get("items"), after.get("items"), path + "[]", published);
        }
        boolean closed = isClosed(before);
        if (closed != isClosed(after)) {
            add(closed == published, path, closed ? "other properties are now allowed" : "other properties are refused");
        }
    }

    private void enums(JsonNode before, JsonNode after, String path, boolean published) {
        boolean was = before.has("enum");
        boolean is = after.has("enum");
        Set<String> old = values(before.path("enum"));
        Set<String> next = values(after.path("enum"));
        if (was && (!is || !old.containsAll(next))) {
            add(published, path, "the accepted values grew");
        }
        if (is && (!was || !next.containsAll(old))) {
            add(!published, path, "the accepted values shrank");
        }
    }

    private static boolean isClosed(JsonNode schema) {
        JsonNode additional = schema.path("additionalProperties");
        return additional.isBoolean() && !additional.asBoolean();
    }

    private static Set<String> names(JsonNode object) {
        Set<String> names = new TreeSet<>();
        object.fieldNames().forEachRemaining(names::add);
        return names;
    }

    private static Set<String> values(JsonNode array) {
        Set<String> values = new TreeSet<>();
        array.forEach(v -> values.add(v.asText()));
        return values;
    }

    private static Set<String> union(Set<String> a, Set<String> b) {
        Set<String> all = new TreeSet<>(a);
        all.addAll(b);
        return all;
    }
}
