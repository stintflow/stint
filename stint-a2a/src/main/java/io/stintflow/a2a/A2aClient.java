package io.stintflow.a2a;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.stintflow.wire.Json;

/**
 * The A2A client (SDD 4.8, RF2, RF4): JSON-RPC 2.0 over the JDK's {@link HttpClient}, with {@code SendMessage},
 * {@code GetTask} and {@code CancelTask}. The input travels as a DataPart, never as text; the bearer is the token of this
 * contract and peer (RF11). The method and field names follow the A2A v1.0 vocabulary of the SDD; they live only here, so a
 * difference found against a reference server is a change in this class.
 */
public final class A2aClient {

    private final HttpClient http;
    private final AtomicLong ids = new AtomicLong();

    public A2aClient() {
        this(HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build());
    }

    public A2aClient(HttpClient http) {
        this.http = http;
    }

    /** The Agent Card at {@code url}. */
    public JsonNode card(URI url) {
        try {
            HttpResponse<byte[]> response = http.send(HttpRequest.newBuilder(url).timeout(Duration.ofSeconds(10)).GET().build(),
                    HttpResponse.BodyHandlers.ofByteArray());
            if (response.statusCode() != 200) {
                throw new A2aException("The card answered HTTP " + response.statusCode());
            }
            return Json.read(response.body());
        } catch (IOException e) {
            throw new A2aException("The card cannot be fetched: " + e.getClass().getSimpleName(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new A2aException("Interrupted while fetching the card", e);
        }
    }

    /**
     * @param taskId the task to continue (an answer to {@code input-required}), or {@code null} for a new one
     * @param push   where to push the result, or {@code null} to be polled
     */
    public RemoteTask send(URI endpoint, JsonNode data, String taskId, PushTarget push, String bearer) {
        ObjectNode params = Json.obj();
        ObjectNode message = params.putObject("message");
        message.put("messageId", UUID.randomUUID().toString()).put("role", "user");
        if (taskId != null) {
            message.put("taskId", taskId);
        }
        message.putArray("parts").addObject().put("kind", "data").set("data", data);
        if (push != null) {
            params.putObject("configuration").putObject("pushNotificationConfig").put("url", push.url().toString())
                    .put("token", push.token());
        }
        return RemoteTask.from(rpc(endpoint, "SendMessage", params, bearer));
    }

    public RemoteTask get(URI endpoint, String taskId, String bearer) {
        return RemoteTask.from(rpc(endpoint, "GetTask", Json.obj().put("id", taskId), bearer));
    }

    public void cancel(URI endpoint, String taskId, String bearer) {
        rpc(endpoint, "CancelTask", Json.obj().put("id", taskId), bearer);
    }

    private JsonNode rpc(URI endpoint, String method, ObjectNode params, String bearer) {
        ObjectNode request = Json.obj().put("jsonrpc", "2.0").put("id", ids.incrementAndGet()).put("method", method);
        request.set("params", params);
        HttpRequest.Builder builder = HttpRequest.newBuilder(endpoint).timeout(Duration.ofSeconds(30))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(request.toString(), StandardCharsets.UTF_8));
        if (bearer != null) {
            builder.header("Authorization", "Bearer " + bearer);
        }
        try {
            HttpResponse<byte[]> response = http.send(builder.build(), HttpResponse.BodyHandlers.ofByteArray());
            if (response.statusCode() / 100 != 2) {
                throw new A2aException(method + " answered HTTP " + response.statusCode());
            }
            JsonNode body = Json.read(response.body());
            if (body.has("error")) {
                throw new A2aException(method + " failed: " + body.path("error").path("message").asText("no message"));
            }
            return body.path("result");
        } catch (IOException e) {
            throw new A2aException(method + " could not reach the peer: " + e.getClass().getSimpleName(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new A2aException("Interrupted during " + method, e);
        }
    }
}
