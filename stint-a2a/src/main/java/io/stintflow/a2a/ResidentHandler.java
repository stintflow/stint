package io.stintflow.a2a;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.stintflow.spi.AuditLog;
import io.stintflow.spi.ErrorInfo.StandardType;
import io.stintflow.spi.Sensitivity;
import io.stintflow.wire.Json;
import io.stintflow.worker.TaskContext;
import io.stintflow.worker.TaskFailure;
import io.stintflow.worker.TaskHandler;
import io.stintflow.worker.agent.OutputValidator;

/**
 * The step of a resident participant (SDD 4.8). The agent is not started by Stint: the handler asks the one that is up, over
 * A2A, and waits for its answer — by push when the resident supports it, by polling otherwise.
 * <ul>
 *   <li>data above the {@code ceiling} never reaches it (RF8);</li>
 *   <li>the input goes as a DataPart with the skill; the task id is kept per instance so the instance can cancel it (RF2, CA4);</li>
 *   <li>{@code input-required} asks the {@link InputProvider} and answers on the same task (RF4, CA3);</li>
 *   <li>{@code failed}, {@code rejected} and {@code canceled} become the engine's error categories (RF4);</li>
 *   <li>the artifact is validated against the schema before it becomes the result (RF3, CA2);</li>
 *   <li>past the deadline the remote task is cancelled and the engine gets a timeout;</li>
 *   <li>each execution is audited with the actor, the cause and the task id, never a value (RF9).</li>
 * </ul>
 */
public final class ResidentHandler implements TaskHandler {

    private static final Executor RUNNERS = Executors.newVirtualThreadPerTaskExecutor();

    private record Active(URI endpoint, String taskId) {
    }

    private final ResidentSpec spec;
    private final A2aClient client;
    private final PushReceiver receiver;
    private final InputProvider input;
    private final AuditLog audit;
    private final Map<String, List<Active>> active = new ConcurrentHashMap<>();
    private final Map<String, Boolean> cancelled = new ConcurrentHashMap<>();

    /** @param receiver the push route, or {@code null} to poll only */
    public ResidentHandler(ResidentSpec spec, A2aClient client, PushReceiver receiver, InputProvider input, AuditLog audit) {
        this.spec = spec;
        this.client = client;
        this.receiver = receiver;
        this.input = input;
        this.audit = audit;
    }

    @Override
    public CompletionStage<JsonNode> execute(TaskContext ctx) {
        return CompletableFuture.supplyAsync(() -> run(ctx), RUNNERS);
    }

    /** CA4: cancels the remote tasks of an instance that was cancelled. */
    public void cancel(String instanceId) {
        cancelled.put(instanceId, true);
        for (Active task : active.getOrDefault(instanceId, List.of())) {
            try {
                client.cancel(task.endpoint(), task.taskId(), spec.bearer());
            } catch (A2aException e) {
                // the loop sees the flag and ends anyway
            }
        }
    }

    private JsonNode run(TaskContext ctx) {
        String[] outcome = {"failed"};
        String[] remoteTask = {null};
        try {
            JsonNode result = converse(ctx, outcome, remoteTask);
            outcome[0] = "answered";
            return result;
        } finally {
            record(ctx, outcome[0], remoteTask[0]);
            active.remove(ctx.instanceId());
            cancelled.remove(ctx.instanceId());
        }
    }

    private JsonNode converse(TaskContext ctx, String[] outcome, String[] remoteTask) {
        Sensitivity level = ctx.sensitivity() == null ? Sensitivity.RESTRICTED : ctx.sensitivity();
        if (level.compareTo(spec.ceiling()) > 0) {
            outcome[0] = "refused";
            throw failure(StandardType.AUTHORIZATION, spec.id() + " may not receive " + level.wireName() + " data");
        }
        URI endpoint;
        RemoteTask task;
        try {
            endpoint = URI.create(client.card(spec.card()).path("url").asText());
            ObjectNode data = Json.obj().put("skill", spec.skill()).put("instanceId", ctx.instanceId())
                    .put("correlationId", ctx.correlationId());
            data.set("input", ctx.input());
            task = client.send(endpoint, data, null, spec.push(), spec.bearer());
        } catch (A2aException e) {
            throw failure(StandardType.COMMUNICATION, spec.id() + " is not reachable: " + e.getMessage());
        }
        remoteTask[0] = task.id();
        active.computeIfAbsent(ctx.instanceId(), k -> new CopyOnWriteArrayList<>()).add(new Active(endpoint, task.id()));
        CompletableFuture<RemoteTask> pushed = expect(task);
        try {
            while (true) {
                if (cancelled.containsKey(ctx.instanceId())) {
                    outcome[0] = "canceled";
                    throw failure(StandardType.RUNTIME, "the instance was canceled, and so was the task of " + spec.id());
                }
                switch (task.state()) {
                    case "completed" -> {
                        return finish(task, outcome);
                    }
                    case "failed" -> throw failure(StandardType.RUNTIME, "the task of " + spec.id() + " failed");
                    case "rejected" -> {
                        outcome[0] = "refused";
                        throw failure(StandardType.AUTHORIZATION, spec.id() + " rejected the task");
                    }
                    case "canceled" -> {
                        outcome[0] = "canceled";
                        throw failure(StandardType.RUNTIME, "the task of " + spec.id() + " was canceled");
                    }
                    case "input-required" -> {
                        if (input == InputProvider.REMOTE) {
                            task = await(ctx, endpoint, task, pushed, outcome);
                            continue;
                        }
                        JsonNode answer = awaitAnswer(ctx, endpoint, task, outcome);
                        task = client.send(endpoint, answer, task.id(), null, spec.bearer());
                        pushed = expect(task);
                        continue;
                    }
                    default -> {
                        // submitted or working: wait below
                    }
                }
                task = await(ctx, endpoint, task, pushed, outcome);
                pushed = pushed != null && pushed.isDone() ? expect(task) : pushed;
            }
        } catch (A2aException e) {
            throw failure(StandardType.COMMUNICATION, spec.id() + " is not reachable: " + e.getMessage());
        } finally {
            if (receiver != null) {
                receiver.forget(task.id());
            }
        }
    }

    /** The human's answer to an {@code input-required} task, awaited only until the deadline or the cancellation of the instance. */
    private JsonNode awaitAnswer(TaskContext ctx, URI endpoint, RemoteTask task, String[] outcome) {
        CompletableFuture<JsonNode> answer = input.answer(task.question() == null ? Json.obj() : task.question())
                .toCompletableFuture();
        while (!answer.isDone()) {
            if (cancelled.containsKey(ctx.instanceId())) {
                outcome[0] = "canceled";
                throw failure(StandardType.RUNTIME, "the instance was canceled, and so was the task of " + spec.id());
            }
            if (ctx.deadline() != null && !Instant.now().isBefore(ctx.deadline())) {
                outcome[0] = "timeout";
                try {
                    client.cancel(endpoint, task.id(), spec.bearer());
                } catch (A2aException e) {
                    // the timeout is reported either way
                }
                throw failure(StandardType.TIMEOUT, "nobody answered " + spec.id() + " in time");
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw failure(StandardType.RUNTIME, "interrupted while waiting for the answer to " + spec.id());
            }
        }
        return answer.join();
    }

    private CompletableFuture<RemoteTask> expect(RemoteTask task) {
        return receiver != null && spec.push() != null && !task.terminal() ? receiver.expect(task.id(), spec.push().token())
                : null;
    }

    /** Waits one poll interval — ending early on a push, a cancellation or the deadline — and then asks for the task. */
    private RemoteTask await(TaskContext ctx, URI endpoint, RemoteTask task, CompletableFuture<RemoteTask> pushed,
            String[] outcome) {
        Instant until = Instant.now().plus(spec.pollEvery());
        while (Instant.now().isBefore(until)) {
            if (pushed != null && pushed.isDone()) {
                return pushed.join();
            }
            if (cancelled.containsKey(ctx.instanceId())) {
                return task;
            }
            if (ctx.deadline() != null && !Instant.now().isBefore(ctx.deadline())) {
                outcome[0] = "timeout";
                try {
                    client.cancel(endpoint, task.id(), spec.bearer());
                } catch (A2aException e) {
                    // the timeout is reported either way
                }
                throw failure(StandardType.TIMEOUT, spec.id() + " did not answer in time");
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw failure(StandardType.RUNTIME, "interrupted while waiting for " + spec.id());
            }
        }
        return pushed != null && pushed.isDone() ? pushed.join() : client.get(endpoint, task.id(), spec.bearer());
    }

    private JsonNode finish(RemoteTask task, String[] outcome) {
        List<String> violations = OutputValidator.violations(spec.schema(), task.data());
        if (!violations.isEmpty()) {
            outcome[0] = "invalid";
            throw failure(StandardType.VALIDATION, "the artifact of " + spec.id() + " does not fit its schema: "
                    + String.join("; ", violations));
        }
        return task.data();
    }

    private void record(TaskContext ctx, String outcome, String remoteTask) {
        Map<String, String> detail = new java.util.LinkedHashMap<>();
        detail.put("actor", spec.id());
        detail.put("skill", spec.skill());
        if (ctx.lineage() != null && ctx.lineage().causationId() != null) {
            detail.put("causation", ctx.lineage().causationId());
        }
        if (remoteTask != null) {
            detail.put("task", remoteTask);
        }
        audit.append(new AuditLog.AuditRecord(ctx.instanceId(), ctx.chainId(), Instant.now(), "resident", ctx.taskId(),
                ctx.sensitivity(), spec.id(), outcome, detail));
    }

    private static TaskFailure failure(StandardType type, String detail) {
        return new TaskFailure(type.uri(), type.status(), detail, (Duration) null);
    }
}
