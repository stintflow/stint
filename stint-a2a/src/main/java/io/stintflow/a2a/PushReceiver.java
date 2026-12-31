package io.stintflow.a2a;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * The entry route for push notifications (SDD 4.8, RF3, RF11): a push is taken only for a task someone waits for and only
 * with the token that was handed out for it, once. The task it carries is handed to the waiting handler, which validates
 * the artifact against the schema before anything resumes.
 */
public final class PushReceiver {

    public enum Status { ACCEPTED, UNAUTHORIZED, UNKNOWN_TASK }

    private record Waiting(String token, CompletableFuture<RemoteTask> future) {
    }

    private final Map<String, Waiting> waiting = new ConcurrentHashMap<>();

    /** Waits for a push of {@code taskId}, to be presented with {@code token}. */
    public CompletableFuture<RemoteTask> expect(String taskId, String token) {
        CompletableFuture<RemoteTask> future = new CompletableFuture<>();
        waiting.put(taskId, new Waiting(token, future));
        return future;
    }

    public void forget(String taskId) {
        waiting.remove(taskId);
    }

    /**
     * A push signed with HMAC-SHA256 instead of carrying the token of the task: it is taken only for a task someone waits for,
     * with a signature that matches the raw body under {@code secret}, once.
     */
    public Status receiveSigned(String secret, String signatureHex, byte[] rawBody, JsonNode body) {
        JsonNode task = body.has("task") ? body.get("task") : body;
        Waiting pending = waiting.get(task.path("id").asText());
        if (pending == null) {
            return Status.UNKNOWN_TASK;
        }
        if (!HmacPushSignature.verify(secret, rawBody, signatureHex)) {
            return Status.UNAUTHORIZED;
        }
        if (!waiting.remove(task.path("id").asText(), pending)) {
            return Status.UNKNOWN_TASK;
        }
        pending.future().complete(RemoteTask.from(task));
        return Status.ACCEPTED;
    }

    /** @param bearer the token the peer presented; @param body the pushed task */
    public Status receive(String bearer, JsonNode body) {
        JsonNode task = body.has("task") ? body.get("task") : body;
        Waiting pending = waiting.get(task.path("id").asText());
        if (pending == null) {
            return Status.UNKNOWN_TASK;
        }
        if (bearer == null || !MessageDigest.isEqual(bearer.getBytes(StandardCharsets.UTF_8),
                pending.token().getBytes(StandardCharsets.UTF_8))) {
            return Status.UNAUTHORIZED;
        }
        if (!waiting.remove(task.path("id").asText(), pending)) {
            return Status.UNKNOWN_TASK;
        }
        pending.future().complete(RemoteTask.from(task));
        return Status.ACCEPTED;
    }
}
