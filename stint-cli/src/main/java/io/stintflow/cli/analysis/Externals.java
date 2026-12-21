package io.stintflow.cli.analysis;

import java.util.List;

/** The facts published from outside the analyzed definitions: exact types, or prefixes ending in {@code *}. */
public record Externals(List<String> patterns) {

    public Externals {
        patterns = List.copyOf(patterns);
    }

    public boolean declares(String type) {
        return patterns.stream().anyMatch(p -> p.endsWith("*")
                ? type.startsWith(p.substring(0, p.length() - 1))
                : type.equals(p));
    }
}
