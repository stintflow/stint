package io.stintflow.worker.agent;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.PathMatcher;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.stintflow.spi.Sensitivity;
import io.stintflow.wire.Json;
import io.stintflow.worker.tools.ToolSpec;
import io.stintflow.worker.workspace.WorkspaceSpec;

/**
 * Serves the subagents of one invocation of a parent agent (SDD 4.9, RF2, RF3, RF8, RF9). The parent never starts a
 * subagent itself: it asks the harness, which runs it in the parent's workspace, inside the subagent's own write scope,
 * budget slice and call limit. What cannot be served comes back as a structured {@code {error: {type, ...}}}, never as
 * an exception, so the parent can react. Each call is a run recorded under the parent, without content.
 */
public final class SubagentBroker {

    private final String parent;
    private final Map<String, SubagentSpec> specs = new LinkedHashMap<>();
    private final List<AgentRuntime> runtimes;
    private final RuntimePolicy policy;
    private final Sensitivity level;
    private final Path workdir;
    private final Duration timeout;
    private final AgentTelemetry telemetry;
    private final String chainId;
    private final Map<String, Integer> calls = new HashMap<>();
    private final Map<String, Long> spent = new HashMap<>();

    public SubagentBroker(String parent, List<SubagentSpec> subagents, List<String> parentTools, List<AgentRuntime> runtimes,
            RuntimePolicy policy, Sensitivity level, Path workdir, Duration timeout, AgentTelemetry telemetry, String chainId) {
        for (SubagentSpec spec : subagents) {
            for (String tool : spec.tools()) {
                if (parentTools.stream().noneMatch(p -> ToolSpec.parse(p).covers(ToolSpec.parse(tool)))) {
                    throw new IllegalArgumentException("The subagent " + spec.id() + " has the tool " + tool
                            + ", which its parent " + parent + " does not have");
                }
            }
            specs.put(spec.id(), spec);
        }
        this.parent = parent;
        this.runtimes = List.copyOf(runtimes);
        this.policy = policy;
        this.level = level == null ? Sensitivity.RESTRICTED : level;
        this.workdir = workdir;
        this.timeout = timeout;
        this.telemetry = telemetry;
        this.chainId = chainId;
    }

    public List<SubagentSpec> subagents() {
        return List.copyOf(specs.values());
    }

    /** How many times the subagent ran in this invocation. */
    public int calls(String id) {
        return calls.getOrDefault(id, 0);
    }

    /** Runs the subagent {@code id} on {@code input}; the answer, or {@code {error: {type, ...}}}. */
    public synchronized JsonNode call(String id, JsonNode input) {
        SubagentSpec spec = specs.get(id);
        if (spec == null) {
            return error("unknown-subagent").put("subagent", id).root;
        }
        long started = System.nanoTime();
        if (level.compareTo(spec.ceiling()) > 0) {
            record(spec, null, started, "refused", 0, 0);
            return error("level-above-ceiling").put("subagent", id).root;
        }
        if (calls(id) >= spec.maxCalls()) {
            record(spec, null, started, "refused", 0, 0);
            return error("calls-exceeded").put("subagent", id).put("maxCalls", spec.maxCalls()).root;
        }
        if (spent.getOrDefault(id, 0L) >= spec.budget()) {
            record(spec, null, started, "refused", 0, 0);
            return error("budget-exceeded").put("subagent", id).put("budget", spec.budget()).root;
        }
        List<String> installed = runtimes.stream().map(AgentRuntime::name).filter(spec.runtime()::equals).toList();
        RuntimePolicy.Choice choice = policy.choose(level, installed).orElse(null);
        AgentRuntime runtime = choice == null ? null
                : runtimes.stream().filter(r -> r.name().equals(choice.runtime())).findFirst().orElse(null);
        if (runtime == null) {
            record(spec, null, started, "refused", 0, 0);
            return error("no-runtime").put("subagent", id).root;
        }
        calls.merge(id, 1, Integer::sum);
        Path inputDir = null;
        try {
            Map<String, String> before = snapshot(workdir);
            inputDir = Files.createTempDirectory("stint-sub-");
            Path inputFile = inputDir.resolve("payload.json");
            Path schemaFile = inputDir.resolve("schema.json");
            Files.write(inputFile, Json.bytes(input == null ? Json.obj() : input));
            Files.write(schemaFile, Json.bytes(spec.schema()));
            AgentOutput output = runtime.run(new AgentInvocation(spec.id(), workdir, inputFile, schemaFile, spec.schema(),
                    spec.role(), spec.tools(), choice.model(), timeout));
            spent.merge(id, output.inputTokens() + output.outputTokens(), Long::sum);

            List<String> outside = outsideScope(changed(before, snapshot(workdir)), WorkspaceSpec.writeScope(spec.tools()));
            if (!outside.isEmpty()) {
                outside.forEach(f -> {
                    if (!before.containsKey(f)) {
                        workdir.resolve(f).toFile().delete();
                    }
                });
                record(spec, choice, started, "refused", output.inputTokens(), output.outputTokens());
                ErrBuilder e = error("scope-violation").put("subagent", id);
                outside.forEach(e.putArray("files")::add);
                return e.root;
            }
            List<String> violations = OutputValidator.violations(spec.schema(), output.output());
            if (!violations.isEmpty()) {
                record(spec, choice, started, "invalid", output.inputTokens(), output.outputTokens());
                ErrBuilder e = error("invalid-output").put("subagent", id);
                violations.forEach(e.putArray("violations")::add);
                return e.root;
            }
            record(spec, choice, started, "ok", output.inputTokens(), output.outputTokens());
            return output.output();
        } catch (AgentRuntimeException e) {
            boolean timedOut = e.reason() == AgentRuntimeException.Reason.TIMEOUT;
            record(spec, choice, started, timedOut ? "timeout" : "failed", 0, 0);
            return error(timedOut ? "timeout" : "runtime-failed").put("subagent", id).root;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            deleteTree(inputDir);
        }
    }

    private void record(SubagentSpec spec, RuntimePolicy.Choice choice, long started, String outcome, long in, long out) {
        telemetry.record(new AgentRun(spec.id(), null, chainId, choice == null ? spec.runtime() : choice.runtime(),
                choice == null ? null : choice.model(), (System.nanoTime() - started) / 1_000_000, outcome, null, in, out,
                parent));
    }

    private static ErrBuilder error(String type) {
        return new ErrBuilder(type);
    }

    /** Builds {@code {error: {type, ...}}}. */
    private static final class ErrBuilder {
        final ObjectNode root = Json.obj();
        final ObjectNode error = root.putObject("error");

        ErrBuilder(String type) {
            error.put("type", type);
        }

        ErrBuilder put(String key, String value) {
            error.put(key, value);
            return this;
        }

        ErrBuilder put(String key, long value) {
            error.put(key, value);
            return this;
        }

        com.fasterxml.jackson.databind.node.ArrayNode putArray(String key) {
            return error.putArray(key);
        }
    }

    private static Map<String, String> snapshot(Path dir) throws IOException {
        Map<String, String> files = new HashMap<>();
        try (Stream<Path> walk = Files.walk(dir)) {
            for (Path file : (Iterable<Path>) walk.filter(Files::isRegularFile)::iterator) {
                String rel = dir.relativize(file).toString().replace('\\', '/');
                if (rel.startsWith(".git/")) {
                    continue;
                }
                files.put(rel, Files.size(file) + ":" + Files.getLastModifiedTime(file).toMillis());
            }
        }
        return files;
    }

    private static List<String> changed(Map<String, String> before, Map<String, String> after) {
        List<String> changed = new ArrayList<>();
        after.forEach((file, mark) -> {
            if (!mark.equals(before.get(file))) {
                changed.add(file);
            }
        });
        changed.sort(Comparator.naturalOrder());
        return changed;
    }

    private static List<String> outsideScope(List<String> files, List<String> writeScope) {
        List<PathMatcher> allowed = writeScope.stream()
                .map(glob -> FileSystems.getDefault().getPathMatcher("glob:" + glob)).toList();
        return files.stream().filter(f -> allowed.stream().noneMatch(m -> m.matches(Path.of(f)))).toList();
    }

    private static void deleteTree(Path dir) {
        if (dir == null || !Files.exists(dir)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(dir)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
        } catch (IOException e) {
            // best effort
        }
    }
}
