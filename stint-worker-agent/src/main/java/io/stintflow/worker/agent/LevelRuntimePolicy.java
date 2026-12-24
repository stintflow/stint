package io.stintflow.worker.agent;

import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import io.stintflow.spi.Sensitivity;

/**
 * The standard policy: for each level, the runtimes it allows and the model each one uses. The first preferred runtime
 * the level allows wins; a level with no entry allows none, and a missing level counts as restricted (the safe side).
 */
public final class LevelRuntimePolicy implements RuntimePolicy {

    private final Map<Sensitivity, Map<String, String>> allowed;

    private LevelRuntimePolicy(Map<Sensitivity, Map<String, String>> allowed) {
        this.allowed = allowed;
    }

    public static LevelRuntimePolicy of(Map<Sensitivity, Map<String, String>> allowed) {
        Map<Sensitivity, Map<String, String>> copy = new EnumMap<>(Sensitivity.class);
        allowed.forEach((level, runtimes) -> copy.put(level, Map.copyOf(runtimes)));
        return new LevelRuntimePolicy(copy);
    }

    @Override
    public Optional<Choice> choose(Sensitivity level, List<String> preferred) {
        Map<String, String> at = allowed.getOrDefault(level == null ? Sensitivity.RESTRICTED : level, Map.of());
        for (String runtime : preferred) {
            if (at.containsKey(runtime)) {
                return Optional.of(new Choice(runtime, at.get(runtime)));
            }
        }
        return Optional.empty();
    }
}
