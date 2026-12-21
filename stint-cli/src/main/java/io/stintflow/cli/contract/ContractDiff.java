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
        BREAKING, COMPATIBLE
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
        return diff.changes;
    }

    private void add(boolean breaking, String path, String message) {
        changes.add(new Change(breaking ? Kind.BREAKING : Kind.COMPATIBLE, path, message));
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
