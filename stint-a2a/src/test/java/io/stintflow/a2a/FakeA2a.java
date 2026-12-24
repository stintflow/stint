package io.stintflow.a2a;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BiFunction;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpServer;

import io.stintflow.wire.Json;

/** A scripted A2A server on loopback: /card serves the Agent Card, /rpc answers JSON-RPC by a rule and remembers what it was asked. */
final class FakeA2a implements AutoCloseable {

    final HttpServer server;
    final List<JsonNode> requests = new CopyOnWriteArrayList<>();
    final List<String> authorizations = new CopyOnWriteArrayList<>();
    volatile ObjectNode card;
    private volatile BiFunction<String, JsonNode, JsonNode> rule = (method, params) -> Json.obj();

    FakeA2a() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/card", exchange -> {
            byte[] body = card.toString().getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.createContext("/rpc", exchange -> {
            JsonNode request = Json.read(exchange.getRequestBody().readAllBytes());
            requests.add(request);
            authorizations.add(exchange.getRequestHeaders().getFirst("Authorization"));
            JsonNode result = rule.apply(request.path("method").asText(), request.path("params"));
            ObjectNode response = Json.obj().put("jsonrpc", "2.0");
            response.set("id", request.get("id"));
            if (result != null && result.has("__error")) {
                response.putObject("error").put("code", -32000).put("message", result.get("__error").asText());
            } else {
                response.set("result", result);
            }
            byte[] body = response.toString().getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
        card = CardGenerator.generate("ops-claw", rpc(), List.of("triage-conflict"), true);
    }

    URI rpc() {
        return URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/rpc");
    }

    URI cardUri() {
        return URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/card");
    }

    void answer(BiFunction<String, JsonNode, JsonNode> rule) {
        this.rule = rule;
    }

    List<JsonNode> calls(String method) {
        List<JsonNode> calls = new ArrayList<>();
        for (JsonNode request : requests) {
            if (request.path("method").asText().equals(method)) {
                calls.add(request);
            }
        }
        return calls;
    }

    static ObjectNode task(String id, String state) {
        ObjectNode task = Json.obj().put("id", id).put("kind", "task");
        task.putObject("status").put("state", state);
        return task;
    }

    static ObjectNode completed(String id, String dataJson) {
        ObjectNode task = task(id, "completed");
        task.putArray("artifacts").addObject().putArray("parts").addObject().put("kind", "data")
                .set("data", Json.read(dataJson.getBytes(StandardCharsets.UTF_8)));
        return task;
    }

    static ObjectNode inputRequired(String id, String questionJson) {
        ObjectNode task = task(id, "input-required");
        ((ObjectNode) task.get("status")).putObject("message").putArray("parts").addObject().put("kind", "data")
                .set("data", Json.read(questionJson.getBytes(StandardCharsets.UTF_8)));
        return task;
    }

    @Override
    public void close() {
        server.stop(0);
    }
}
