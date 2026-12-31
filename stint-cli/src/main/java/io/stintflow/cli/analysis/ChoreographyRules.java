package io.stintflow.cli.analysis;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import io.stintflow.cli.analysis.Definitions.Event;
import io.stintflow.cli.analysis.Definitions.Use;
import io.stintflow.spi.wire.StintEvents;

/** The rules that only show up with every definition in sight (SDD 4.1, RF2). */
public final class ChoreographyRules {

    private ChoreographyRules() {
    }

    /** The load diagnostics plus the choreography ones, in the output order. */
    public static List<Diagnostic> lint(Definitions definitions, Externals externals) {
        List<Diagnostic> found = new ArrayList<>(definitions.diagnostics());
        List<Event> events = definitions.loaded().stream().flatMap(d -> d.events().stream()).toList();
        Set<String> produced = new HashSet<>();
        Set<String> consumed = new HashSet<>();
        for (Event event : events) {
            if (event.type() != null) {
                (event.use() == Use.EMIT ? produced : consumed).add(event.type());
            }
        }
        for (Event event : events) {
            String type = event.type();
            if (type == null) {
                found.add(warning("dynamic-emit-type", event, "the emitted type is an expression: it is not in the graph"));
            } else if (event.use() == Use.EMIT) {
                if (!consumed.contains(type) && !externals.declares(type)) {
                    found.add(warning("emit-without-consumer", event, "no definition consumes " + type));
                }
            } else if (StintEvents.isReservedType(type) || type.startsWith(StintEvents.REVIEW_TYPE_PREFIX)) {
                found.add(error("reserved-type", event, type + " is reserved for the engine's protocol"));
            } else if (!produced.contains(type) && !externals.declares(type)) {
                String rule = event.use() == Use.START ? "start-without-producer" : "listen-without-producer";
                found.add(error(rule, event, "no definition emits " + type
                        + " (declare it external if it is published elsewhere)"));
            }
        }
        cycles(events, found);
        found.sort(Diagnostic.ORDER);
        return found;
    }

    /** One warning per group of definitions that can trigger one another again. */
    private static void cycles(List<Event> events, List<Diagnostic> found) {
        Map<String, Set<String>> next = new LinkedHashMap<>();
        for (Event emit : events) {
            if (emit.use() != Use.EMIT || emit.type() == null) {
                continue;
            }
            for (Event other : events) {
                if (other.use() != Use.EMIT && emit.type().equals(other.type())) {
                    next.computeIfAbsent(emit.definition(), k -> new TreeSet<>()).add(other.definition());
                }
            }
        }
        Set<Set<String>> reported = new HashSet<>();
        for (String start : next.keySet()) {
            Set<String> reachable = reachable(next, start);
            if (!reachable.contains(start)) {
                continue;
            }
            Set<String> cycle = new TreeSet<>();
            for (String other : reachable) {
                if (reachable(next, other).contains(start)) {
                    cycle.add(other);
                }
            }
            if (!reported.add(cycle)) {
                continue;
            }
            events.stream()
                    .filter(e -> e.use() == Use.EMIT && e.type() != null && cycle.contains(e.definition())
                            && next.getOrDefault(e.definition(), Set.of()).stream().anyMatch(cycle::contains))
                    .min(Comparator.comparing(Event::file).thenComparingInt(Event::line))
                    .ifPresent(first -> found.add(warning("event-cycle", first,
                            "events cycle between " + String.join(", ", cycle))));
        }
    }

    private static Set<String> reachable(Map<String, Set<String>> next, String start) {
        Set<String> seen = new HashSet<>();
        Deque<String> pending = new ArrayDeque<>(next.getOrDefault(start, Set.of()));
        while (!pending.isEmpty()) {
            String id = pending.pop();
            if (seen.add(id)) {
                pending.addAll(next.getOrDefault(id, Set.of()));
            }
        }
        return seen;
    }

    private static Diagnostic error(String rule, Event at, String message) {
        return new Diagnostic(rule, Diagnostic.Severity.ERROR, at.file(), at.line(), at.column(), message);
    }

    private static Diagnostic warning(String rule, Event at, String message) {
        return new Diagnostic(rule, Diagnostic.Severity.WARNING, at.file(), at.line(), at.column(), message);
    }
}
