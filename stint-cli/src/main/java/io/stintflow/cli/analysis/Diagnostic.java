package io.stintflow.cli.analysis;

import java.util.Comparator;

/** One finding over the definitions (SDD 4.1, sec. 4). {@code line} and {@code column} are 1-based, 1 when unknown. */
public record Diagnostic(String rule, Severity severity, String file, int line, int column, String message) {

    public enum Severity {
        ERROR, WARNING
    }

    /** The order every output uses, so two runs over the same files print the same bytes. */
    public static final Comparator<Diagnostic> ORDER = Comparator.comparing(Diagnostic::file)
            .thenComparingInt(Diagnostic::line)
            .thenComparingInt(Diagnostic::column)
            .thenComparing(Diagnostic::rule)
            .thenComparing(Diagnostic::message);
}
