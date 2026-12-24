package io.stintflow.cli;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.stintflow.cli.ui.UiServer;

/** SDD 4.4, RF1, RF2, CA1 and CA3: the page of the choreography, read only. */
class UiTest {

    private static final String WORKFLOWS = "../examples/stint-example-product-meeting/src/main/resources/stint/workflows";
    private static final String CONTRACT = "../examples/stint-example-product-meeting/contracts/choreography.yaml";

    private final HttpClient http = HttpClient.newHttpClient();
    private UiServer ui;

    @BeforeEach
    void start() throws IOException {
        ui = UiServer.start(List.of(Path.of(WORKFLOWS)), List.of("io.stintflow.*", "io.stintflow.examples.*"),
                Path.of(CONTRACT), 0);
    }

    @AfterEach
    void stop() {
        ui.close();
    }

    private HttpResponse<String> get(String path) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + ui.port() + path)).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    /** CA1 */
    @Test
    void the_graph_of_the_scenario_is_served() throws Exception {
        HttpResponse<String> response = get("/api/graph");

        JsonNode graph = new ObjectMapper().readTree(response.body());
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(graph.get("nodes")).extracting(n -> n.get("id").asText())
                .contains("examples:product-meeting", "examples:architecture-adr", "io.stintflow.examples.minutes-published.v1");
        assertThat(graph.get("edges")).extracting(e -> e.get("kind").asText()).contains("produces", "starts");
    }

    @Test
    void the_diagnostics_and_the_contract_are_served() throws Exception {
        JsonNode diagnostics = new ObjectMapper().readTree(get("/api/diagnostics").body());
        JsonNode contract = new ObjectMapper().readTree(get("/api/contract").body());

        assertThat(diagnostics.get("errors").asInt()).isZero();
        assertThat(contract.get("domain").asText()).isEqualTo("examples");
        assertThat(contract.get("publishes")).isNotEmpty();
    }

    @Test
    void the_page_is_static() throws Exception {
        HttpResponse<String> page = get("/");
        HttpResponse<String> script = get("/app.js");

        assertThat(page.statusCode()).isEqualTo(200);
        assertThat(page.headers().firstValue("content-type")).hasValueSatisfying(t -> assertThat(t).startsWith("text/html"));
        assertThat(page.body()).contains("Stint").contains("app.js");
        assertThat(script.statusCode()).isEqualTo(200);
    }

    /** CA3 */
    @ParameterizedTest
    @ValueSource(strings = {"POST", "PUT", "DELETE", "PATCH"})
    void anything_but_get_is_refused(String method) throws Exception {
        for (String path : List.of("/", "/api/graph", "/api/anything")) {
            HttpResponse<String> response = http.send(HttpRequest.newBuilder(
                            URI.create("http://127.0.0.1:" + ui.port() + path))
                    .method(method, HttpRequest.BodyPublishers.ofString("{}")).build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(response.statusCode()).as(method + " " + path).isEqualTo(405);
        }
    }

    @Test
    void an_unknown_path_is_a_404_and_a_foreign_host_a_403() throws Exception {
        assertThat(get("/api/nothing").statusCode()).isEqualTo(404);
        assertThat(get("/../etc/passwd").statusCode()).isIn(400, 404);

        // a page loaded from another name (DNS rebinding) must not read the repository's contracts
        assertThat(rawStatus("evil.example", "/api/graph")).isEqualTo(403);
        assertThat(rawStatus("localhost:" + ui.port(), "/api/graph")).isEqualTo(200);
    }

    /** The JDK client will not send a chosen Host, so speak HTTP by hand. */
    private int rawStatus(String host, String path) throws Exception {
        try (java.net.Socket socket = new java.net.Socket("127.0.0.1", ui.port())) {
            socket.getOutputStream().write(("GET " + path + " HTTP/1.1\r\nHost: " + host + "\r\nConnection: close\r\n\r\n")
                    .getBytes(java.nio.charset.StandardCharsets.US_ASCII));
            String status = new java.io.BufferedReader(new java.io.InputStreamReader(socket.getInputStream())).readLine();
            return Integer.parseInt(status.split(" ")[1]);
        }
    }

    @Test
    void it_listens_on_the_loopback_only() {
        assertThat(ui.address().getAddress().isLoopbackAddress()).isTrue();
    }
}
