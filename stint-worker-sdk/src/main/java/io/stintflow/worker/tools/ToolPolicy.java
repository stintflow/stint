package io.stintflow.worker.tools;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import io.stintflow.spi.Sensitivity;

/**
 * Which inline tools a participant may hold at each level of data (SDD 4.5, RF5). A missing level is
 * {@code restricted}, the safe side:
 * <ul>
 *   <li>{@code restricted}: {@code read} and {@code write} only — nothing that reaches out;</li>
 *   <li>{@code confidential}: also {@code shell} and {@code mcp}, but not {@code url};</li>
 *   <li>{@code internal}: everything.</li>
 * </ul>
 */
public final class ToolPolicy {

    private final Map<Sensitivity, Set<ToolSpec.Kind>> allowed;

    private ToolPolicy(Map<Sensitivity, Set<ToolSpec.Kind>> allowed) {
        this.allowed = allowed;
    }

    public static ToolPolicy standard() {
        Map<Sensitivity, Set<ToolSpec.Kind>> map = new EnumMap<>(Sensitivity.class);
        map.put(Sensitivity.RESTRICTED, Set.of(ToolSpec.Kind.READ, ToolSpec.Kind.WRITE));
        map.put(Sensitivity.CONFIDENTIAL,
                Set.of(ToolSpec.Kind.READ, ToolSpec.Kind.WRITE, ToolSpec.Kind.SHELL, ToolSpec.Kind.MCP));
        map.put(Sensitivity.INTERNAL, Set.of(ToolSpec.Kind.values()));
        return new ToolPolicy(map);
    }

    /** Why {@code tool} is refused at {@code level}, or empty when it is allowed. */
    public Optional<String> refusal(ToolSpec tool, Sensitivity level) {
        Sensitivity at = level == null ? Sensitivity.RESTRICTED : level;
        if (allowed.getOrDefault(at, Set.of()).contains(tool.kind())) {
            return Optional.empty();
        }
        return Optional.of("the tool " + tool + " is not allowed for " + at.wireName() + " data");
    }

    /** Every refusal of a list of tools as written in the contract; one not in the vocabulary is refused too. */
    public List<String> refusals(List<String> tools, Sensitivity level) {
        List<String> refusals = new ArrayList<>();
        for (String text : tools) {
            try {
                refusal(ToolSpec.parse(text), level).ifPresent(refusals::add);
            } catch (IllegalArgumentException e) {
                refusals.add(e.getMessage());
            }
        }
        return refusals;
    }
}
