package io.stintflow.a2a;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;

import io.stintflow.wire.Json;

/** SDD 4.8, RF3, RF5: the HTTP face of the push route, the A2A server and the card. */
class A2aHttpTest {

    private static final JsonNode SCHEMA = Json.read("{\"type\":\"object\",\"required\":[\"conflict\"],\"properties\":{\"conflict\":{\"type\":\"string\"}}}"
            .getBytes(StandardCharsets.UTF_8));
    private static final String TYPE = "io.stintflow.architecture.conflict-detected.v1";

    final List<String> facts = new ArrayList<>();
    final PushReceiver receiver = new PushReceiver();

    private A2aHttp http() throws Exception {
        A2aServer server = new A2aServer(Map.of("peer", new A2aServer.Producer("ops-claw", Map.of(TYPE, SCHEMA))),
                (type, data, actor, id) -> facts.add(type + "|" + actor));
        return A2aHttp.start(0, receiver, server, CardGenerator.generate("stint", URI.create("http://x/a2a"), List.of(TYPE), true));
    }

    private static HttpResponse<String> post(A2aHttp http, String path, String bearer, String body) throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + http.port() + path))
                .POST(HttpRequest.BodyPublishers.ofString(body));
        if (bearer != null) {
            b.header("Authorization", "Bearer " + bearer);
        }
        return HttpClient.newHttpClient().send(b.build(), HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void the_card_is_served_at_the_well_known_path() throws Exception {
        try (A2aHttp http = http()) {
            HttpResponse<String> response = HttpClient.newHttpClient().send(HttpRequest.newBuilder(
                    URI.create("http://127.0.0.1:" + http.port() + "/.well-known/agent-card.json")).build(),
                    HttpResponse.BodyHandlers.ofString());

            assertThat(response.statusCode()).isEqualTo(200);
            assertThat(Json.read(response.body().getBytes(StandardCharsets.UTF_8)).path("name").asText()).isEqualTo("stint");
        }
    }

    @Test
    void a_message_with_the_peer_token_becomes_a_fact_and_a_wrong_token_is_401() throws Exception {
        String message = "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"SendMessage\",\"params\":{\"message\":{\"messageId\":\"m\","
                + "\"parts\":[{\"kind\":\"data\",\"data\":{\"type\":\"" + TYPE + "\",\"data\":{\"conflict\":\"c\"}}}]}}}";
        try (A2aHttp http = http()) {
            assertThat(post(http, "/a2a", "peer", message).statusCode()).isEqualTo(200);
            assertThat(facts).containsExactly(TYPE + "|ops-claw");
            assertThat(post(http, "/a2a", "stolen", message).statusCode()).isEqualTo(401);
            assertThat(facts).hasSize(1);
        }
    }

    @Test
    void a_push_with_the_right_token_completes_the_waiting_task_and_the_wrong_one_is_401_or_404() throws Exception {
        var waiting = receiver.expect("t-1", "tok");
        String body = FakeA2aTasks.completed("t-1");
        try (A2aHttp http = http()) {
            assertThat(post(http, "/push", "bad", body).statusCode()).isEqualTo(401);
            assertThat(waiting).isNotDone();
            assertThat(post(http, "/push", "tok", body).statusCode()).isEqualTo(200);
            assertThat(waiting.join().state()).isEqualTo("completed");
            assertThat(post(http, "/push", "tok", body).statusCode()).isEqualTo(404);
        }
    }

    @Test
    void a_body_that_is_not_json_is_400() throws Exception {
        try (A2aHttp http = http()) {
            assertThat(post(http, "/push", "tok", "not json").statusCode()).isEqualTo(400);
            assertThat(post(http, "/a2a", "peer", "{").statusCode()).isEqualTo(400);
        }
    }

    /** The task body a resident pushes. */
    static final class FakeA2aTasks {
        static String completed(String id) {
            return FakeA2a.completed(id, "{\"verdict\":\"ok\"}").toString();
        }
    }
}
