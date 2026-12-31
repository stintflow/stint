package io.stintflow.a2a;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;

import com.fasterxml.jackson.databind.JsonNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import io.stintflow.wire.Json;

/**
 * The HTTP face of the A2A module (SDD 4.8, RF3, RF5): {@code POST /push} for push notifications (answered by the
 * {@link PushReceiver}), {@code POST /a2a} for the {@link A2aServer}, and the card at {@code /.well-known/agent-card.json}.
 * Status codes: 401 for a token that is not accepted, 404 for a push nobody waits for, 400 for a body that is not JSON.
 */
public final class A2aHttp implements AutoCloseable {

    private final HttpServer server;

    private A2aHttp(HttpServer server) {
        this.server = server;
    }

    /** @param port 0 for any free port */
    public static A2aHttp start(int port, PushReceiver receiver, A2aServer a2a, JsonNode card) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress(port), 0);
        server.createContext("/.well-known/agent-card.json", exchange -> reply(exchange, 200, card.toString()));
        server.createContext("/push", exchange -> {
            JsonNode body = body(exchange);
            if (body == null) {
                return;
            }
            switch (receiver.receive(bearer(exchange), body)) {
                case ACCEPTED -> reply(exchange, 200, "{}");
                case UNAUTHORIZED -> reply(exchange, 401, "{}");
                case UNKNOWN_TASK -> reply(exchange, 404, "{}");
            }
        });
        server.createContext("/a2a", exchange -> {
            JsonNode body = body(exchange);
            if (body == null) {
                return;
            }
            JsonNode response = a2a.handle(bearer(exchange), body);
            boolean unauthorized = response.path("error").path("code").asInt() == -32001
                    && response.path("error").path("message").asText().equals("unauthorized");
            reply(exchange, unauthorized ? 401 : 200, response.toString());
        });
        server.start();
        return new A2aHttp(server);
    }

    public int port() {
        return server.getAddress().getPort();
    }

    @Override
    public void close() {
        server.stop(0);
    }

    private static String bearer(HttpExchange exchange) {
        String header = exchange.getRequestHeaders().getFirst("Authorization");
        return header != null && header.startsWith("Bearer ") ? header.substring(7) : null;
    }

    /** The JSON body, or {@code null} after answering 400. */
    private static JsonNode body(HttpExchange exchange) throws IOException {
        try {
            return Json.read(exchange.getRequestBody().readAllBytes());
        } catch (RuntimeException e) {
            reply(exchange, 400, "{\"error\":\"the body is not JSON\"}");
            return null;
        }
    }

    private static void reply(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
    }
}
