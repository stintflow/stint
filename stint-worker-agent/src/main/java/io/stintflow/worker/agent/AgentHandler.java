package io.stintflow.worker.agent;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.PathMatcher;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.stream.Stream;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.stintflow.spi.BlobStore;
import io.stintflow.spi.ErrorInfo.StandardType;
import io.stintflow.spi.Sensitivity;
import io.stintflow.wire.Json;
import io.stintflow.worker.TaskContext;
import io.stintflow.worker.TaskFailure;
import io.stintflow.worker.TaskHandler;
import io.stintflow.worker.tools.ToolPolicy;
import io.stintflow.worker.workspace.Patch;
import io.stintflow.worker.workspace.Workspace;
import io.stintflow.worker.workspace.WorkspaceSpec;

/**
 * The step of a participant {@code kind: agent} (SDD 4.7). The engine does not trust the tool: before the run the
 * level, the ceiling and the tools are checked and the policy picks runtime and model; the payload goes in as a file
 * outside the workspace; after the run what was written must lie inside {@code write(glob)}, the answer must fit the
 * schema, and the tasks it asks for must be in {@code tools.tasks}. The transcript goes to the blob store; the record
 * of the run carries no content. With {@code workspace {repo, base}} in the input the agent works in a clone (4.11) and
 * its changes leave as {@code patch}.
 */
public final class AgentHandler implements TaskHandler {

    private final AgentSpec spec;
    private final List<AgentRuntime> runtimes;
    private final RuntimePolicy policy;
    private final BlobStore blobs;
    private final AgentTelemetry telemetry;
    private final Path workRoot;
    private final ToolPolicy toolPolicy = ToolPolicy.standard();
    private final EscalationGate escalation;

    public AgentHandler(AgentSpec spec, List<AgentRuntime> runtimes, RuntimePolicy policy, BlobStore blobs,
            AgentTelemetry telemetry, Path workRoot) {
        this(spec, runtimes, policy, blobs, telemetry, workRoot, null);
    }

    /**
     * @param escalation consulted when a run fails on its last attempt (SDD 4.9, RF5); the task then restarts once with the
     *                   guidance in the payload. {@code null}: no escalation.
     */
    public AgentHandler(AgentSpec spec, List<AgentRuntime> runtimes, RuntimePolicy policy, BlobStore blobs,
            AgentTelemetry telemetry, Path workRoot, EscalationGate escalation) {
        this.escalation = escalation;
        this.spec = spec;
        this.runtimes = List.copyOf(runtimes);
        this.policy = policy;
        this.blobs = blobs;
        this.telemetry = telemetry;
        this.workRoot = workRoot;
    }

    @Override
    public CompletionStage<JsonNode> execute(TaskContext ctx) {
        long started = System.nanoTime();
        String[] seen = {null, null}; // runtime, model
        String outcome = "failed";
        URI[] transcript = {null};
        long[] tokens = {0, 0};
        try {
            JsonNode result;
            try {
                result = run(ctx, seen, transcript, tokens, null);
            } catch (Invalid | AgentRuntimeException first) {
                JsonNode guidance = escalate(ctx, first);
                if (guidance == null) {
                    throw first;
                }
                result = run(ctx, seen, transcript, tokens, guidance);
            }
            outcome = "ok";
            return CompletableFuture.completedFuture(result);
        } catch (Refusal e) {
            outcome = "refused";
            return CompletableFuture.failedFuture(e.failure);
        } catch (Invalid e) {
            outcome = "invalid";
            return CompletableFuture.failedFuture(e.failure);
        } catch (AgentRuntimeException e) {
            boolean timeout = e.reason() == AgentRuntimeException.Reason.TIMEOUT;
            if (e.reason() == AgentRuntimeException.Reason.UNREADABLE) {
                outcome = "invalid";
                return CompletableFuture.failedFuture(new TaskFailure(StandardType.VALIDATION.uri(),
                        StandardType.VALIDATION.status(), e.getMessage(), null));
            }
            outcome = timeout ? "timeout" : "failed";
            StandardType type = timeout ? StandardType.TIMEOUT : StandardType.RUNTIME;
            return CompletableFuture.failedFuture(new TaskFailure(type.uri(), type.status(), e.getMessage(), null));
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        } finally {
            telemetry.record(new AgentRun(spec.id(), ctx.instanceId(), ctx.chainId(), seen[0], seen[1],
                    (System.nanoTime() - started) / 1_000_000, outcome, transcript[0], tokens[0], tokens[1], null));
        }
    }

    /**
     * SDD 4.9, RF5: a run that failed to give a valid answer — not one the harness refused — asks the consultant, if the
     * gate says it is time. The history names the task, the attempt and the kind of failure, never content.
     */
    private JsonNode escalate(TaskContext ctx, RuntimeException failure) {
        if (escalation == null) {
            return null;
        }
        String kind;
        if (failure instanceof Invalid) {
            kind = "invalid";
        } else {
            AgentRuntimeException e = (AgentRuntimeException) failure;
            kind = switch (e.reason()) {
                case UNREADABLE -> "invalid";
                case TIMEOUT -> "timeout";
                case EXIT -> "failed";
                case UNSUPPORTED -> null;
            };
        }
        if (kind == null) {
            return null;
        }
        ObjectNode history = Json.obj().put("task", spec.id()).put("attempt", ctx.attempt()).put("failure", kind);
        EscalationGate.Outcome outcome = escalation.consider(ctx.instanceId() + "/" + ctx.taskId(), ctx.attempt(),
                spec.maxAttempts(), history, false);
        return outcome instanceof EscalationGate.Guidance guidance ? guidance.advice() : null;
    }

    private JsonNode run(TaskContext ctx, String[] seen, URI[] transcript, long[] tokens, JsonNode guidance) {
        Sensitivity level = ctx.sensitivity() == null ? Sensitivity.RESTRICTED : ctx.sensitivity();
        if (spec.ceiling() != null && level.compareTo(spec.ceiling()) > 0) {
            throw refusal("the participant " + spec.id() + " may not receive " + level.wireName() + " data");
        }
        List<String> refused = toolPolicy.refusals(spec.inlineTools(), level);
        if (!refused.isEmpty()) {
            throw refusal(String.join("; ", refused));
        }
        List<String> installed = spec.runtimes().stream()
                .filter(name -> runtimes.stream().anyMatch(r -> r.name().equals(name))).toList();
        RuntimePolicy.Choice choice = policy.choose(level, installed).orElseThrow(() -> refusal(
                "no runtime of " + spec.runtimes() + " installed here is allowed for " + level.wireName() + " data"));
        seen[0] = choice.runtime();
        seen[1] = choice.model();
        AgentRuntime runtime = runtimes.stream().filter(r -> r.name().equals(choice.runtime())).findFirst()
                .orElseThrow(() -> new TaskFailure(StandardType.CONFIGURATION.uri(), StandardType.CONFIGURATION.status(),
                        "the runtime " + choice.runtime() + " is not installed in this worker", null));

        List<String> writeScope = WorkspaceSpec.writeScope(spec.inlineTools());
        JsonNode input = ctx.input();
        JsonNode workspaceInput = input == null ? null : input.get("workspace");
        Path inputDir = null;
        Path plainDir = null;
        Workspace workspace = null;
        try {
            Files.createDirectories(workRoot);
            inputDir = Files.createTempDirectory(workRoot, "in-");
            Path workdir;
            if (workspaceInput != null && workspaceInput.isObject()) {
                workspace = Workspace.create(Path.of(workspaceInput.path("repo").asText()),
                        workspaceInput.path("base").asText("HEAD"), writeScope, workRoot);
                workdir = workspace.dir();
            } else {
                plainDir = Files.createTempDirectory(workRoot, "run-");
                workdir = plainDir;
            }
            ObjectNode payload = input != null && input.isObject() ? ((ObjectNode) input).deepCopy() : Json.obj();
            payload.remove("workspace");
            if (guidance != null) {
                payload.set("guidance", guidance);
            }
            SubagentMcp mcp = null;
            if (!spec.subagents().isEmpty()) {
                try {
                    mcp = new SubagentMcp(new SubagentBroker(spec.id(), spec.subagents(), spec.inlineTools(), runtimes, policy,
                            level, workdir, spec.timeout(), telemetry, ctx.chainId()));
                } catch (IllegalArgumentException e) {
                    throw new TaskFailure(StandardType.CONFIGURATION.uri(), StandardType.CONFIGURATION.status(),
                            e.getMessage(), null);
                }
            }
            Path inputFile = inputDir.resolve("payload.json");
            Path schemaFile = inputDir.resolve("schema.json");
            Files.write(inputFile, Json.bytes(payload));
            Files.write(schemaFile, Json.bytes(spec.schema()));

            AgentOutput output = runtime.run(new AgentInvocation(spec.id(), workdir, inputFile, schemaFile, spec.schema(),
                    spec.instruction(), spec.inlineTools(), choice.model(), spec.timeout(), mcp));
            tokens[0] = output.inputTokens();
            tokens[1] = output.outputTokens();
            transcript[0] = blobs.put(output.transcript().getBytes(StandardCharsets.UTF_8),
                    "agent/" + ctx.instanceId() + "/" + ctx.correlationId() + "/transcript").toCompletableFuture().join();

            Patch patch = null;
            List<String> changed;
            if (workspace != null) {
                patch = workspace.patch(blobs, "agent/" + ctx.instanceId() + "/" + ctx.correlationId() + "/patch");
                changed = patch.files();
            } else {
                changed = filesUnder(workdir);
            }
            List<String> outside = outsideScope(changed, writeScope);
            if (!outside.isEmpty()) {
                throw refusal("the agent wrote outside its scope: " + String.join(", ", outside));
            }

            List<String> violations = OutputValidator.violations(spec.schema(), output.output());
            if (!violations.isEmpty()) {
                throw new Invalid(new TaskFailure(StandardType.VALIDATION.uri(), StandardType.VALIDATION.status(),
                        "the answer of " + spec.id() + " does not fit its schema: " + String.join("; ", violations), null));
            }
            for (JsonNode requested : output.output().path("requestedTasks")) {
                String task = requested.path("task").asText("");
                if (!spec.tasks().contains(task)) {
                    throw refusal("the task " + task + " is not one of the tasks of " + spec.id());
                }
            }
            ObjectNode result = ((ObjectNode) output.output()).deepCopy();
            if (patch != null) {
                ObjectNode p = result.putObject("patch");
                p.put("ref", patch.ref().toString()).put("empty", patch.empty());
                patch.files().forEach(p.putArray("files")::add);
            }
            return result;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            if (workspace != null) {
                workspace.close();
            }
            deleteTree(plainDir);
            deleteTree(inputDir);
        }
    }

    private static List<String> outsideScope(List<String> files, List<String> writeScope) {
        List<PathMatcher> allowed = writeScope.stream()
                .map(glob -> FileSystems.getDefault().getPathMatcher("glob:" + glob)).toList();
        List<String> outside = new ArrayList<>();
        for (String file : files) {
            if (allowed.stream().noneMatch(m -> m.matches(Path.of(file)))) {
                outside.add(file);
            }
        }
        return outside;
    }

    private static List<String> filesUnder(Path dir) throws IOException {
        try (Stream<Path> walk = Files.walk(dir)) {
            return walk.filter(Files::isRegularFile).map(p -> dir.relativize(p).toString().replace('\\', '/')).sorted()
                    .toList();
        }
    }

    private static void deleteTree(Path dir) {
        if (dir == null || !Files.exists(dir)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(dir)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
        } catch (IOException e) {
            // best effort: the directory is under the work root, which is the worker's to clean
        }
    }

    private Refusal refusal(String detail) {
        return new Refusal(new TaskFailure(StandardType.AUTHORIZATION.uri(), StandardType.AUTHORIZATION.status(), detail, null));
    }

    /** A run the harness refused; the failure is the standard authorization error. */
    private static final class Refusal extends RuntimeException {
        final TaskFailure failure;

        Refusal(TaskFailure failure) {
            super(failure.getMessage(), null, false, false);
            this.failure = failure;
        }
    }

    /** An answer that does not fit its schema. */
    private static final class Invalid extends RuntimeException {
        final TaskFailure failure;

        Invalid(TaskFailure failure) {
            super(failure.getMessage(), null, false, false);
            this.failure = failure;
        }
    }
}
