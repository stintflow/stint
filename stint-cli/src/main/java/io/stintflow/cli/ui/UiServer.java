package io.stintflow.cli.ui;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import io.stintflow.cli.analysis.ChoreographyGraph;
import io.stintflow.cli.analysis.ChoreographyRules;
import io.stintflow.cli.analysis.Definitions;
import io.stintflow.cli.analysis.Diagnostic;
import io.stintflow.cli.analysis.Externals;
import io.stintflow.cli.contract.Contract;
import io.stintflow.cli.contract.ContractVerifier;

/**
 * The read-only page of the choreography (SDD 4.4, RF1 and RF2), on the model of the knowledge inspector (3b.6): the
 * JDK's own HTTP server, a static page, GET only. It binds the loopback, answers only to a loopback {@code Host}, and
 * reads the files again on every request, so the page follows the repository while the process lives.
 */
public final class UiServer implements AutoCloseable {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Set<String> HOSTS = Set.of("localhost", "127.0.0.1", "[::1]");
    private static final Map<String, String> PAGES = Map.of(
            "/", "index.html", "/index.html", "index.html", "/app.js", "app.js", "/app.css", "app.css");

    private final HttpServer server;
    private final List<Path> paths;
    private final Externals externals;
    private final Path contract;
    private final Options options;
    private volatile ObjectNode timeline;

    /**
     * What the extra screens need besides the definitions.
     *
     * @param against   an older contract to diff with, or {@code null}
     * @param blobstore host:port the OpenShell policy lets a resident reach, or {@code null}
     * @param stint     the same for the Stint route
     */
    public record Options(Path against, String blobstore, String stint) {
        public static final Options NONE = new Options(null, null, null);
    }

    private UiServer(HttpServer server, List<Path> paths, List<String> external, Path contract, Options options) {
        this.server = server;
        this.paths = paths;
        this.externals = new Externals(external);
        this.contract = contract;
        this.options = options;
    }

    public static UiServer start(List<Path> paths, List<String> external, Path contract, int port) throws IOException {
        return start(paths, external, contract, port, Options.NONE);
    }

    public static UiServer start(List<Path> paths, List<String> external, Path contract, int port, Options options)
            throws IOException {
        HttpServer http = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), port), 0);
        UiServer ui = new UiServer(http, List.copyOf(paths), external, contract, options);
        http.createContext("/", ui::handle);
        http.start();
        return ui;
    }

    /** The timeline of a simulation to show next to the graph (SDD 4.4, RF3). */
    public UiServer timeline(ObjectNode timeline) {
        this.timeline = timeline;
        return this;
    }

    public int port() {
        return server.getAddress().getPort();
    }

    public InetSocketAddress address() {
        return server.getAddress();
    }

    @Override
    public void close() {
        server.stop(0);
    }

    private void handle(HttpExchange exchange) throws IOException {
        try {
            if (!exchange.getRequestMethod().equals("GET")) {
                exchange.getResponseHeaders().set("Allow", "GET");
                send(exchange, 405, "text/plain", "method not allowed");
                return;
            }
            String host = exchange.getRequestHeaders().getFirst("Host");
            if (host == null || !HOSTS.contains(host.replaceFirst(":\\d+$", "").toLowerCase(Locale.ROOT))) {
                send(exchange, 403, "text/plain", "forbidden");
                return;
            }
            String path = exchange.getRequestURI().getPath();
            if (PAGES.containsKey(path)) {
                page(exchange, PAGES.get(path));
                return;
            }
            Supplier<JsonNode> api = switch (path) {
                case "/api/graph" -> this::graph;
                case "/api/diagnostics" -> this::diagnostics;
                case "/api/contract" -> () -> UiViews.contract(loaded());
                case "/api/info" -> () -> UiViews.info(paths, contract);
                case "/api/agents" -> () -> UiViews.agents(loaded());
                case "/api/overview" -> () -> UiViews.overview(loaded());
                case "/api/diff" -> () -> UiViews.diff(options.against() == null ? null : Contract.load(options.against()), loaded());
                case "/api/export/asyncapi" -> () -> UiViews.asyncApi(loaded());
                case "/api/export/openshell-policy" -> () -> UiViews.openShell(loaded(), options.blobstore(), options.stint());
                case "/api/timeline" -> () -> timeline == null ? JsonNodeFactory.instance.nullNode() : timeline;
                default -> null;
            };
            if (api == null) {
                send(exchange, 404, "text/plain", "not found");
                return;
            }
            send(exchange, 200, "application/json", JSON.writeValueAsString(api.get()));
        } catch (Contract.Invalid e) {
            // the contract is the user's own file: saying why it does not load is the point of the page
            send(exchange, 422, "application/json", JSON.writeValueAsString(
                    JsonNodeFactory.instance.objectNode().put("error", e.getMessage())));
        } catch (RuntimeException e) {
            // never echo a path or a stack to the page
            exchange.getResponseHeaders().set("Content-Type", "text/plain");
            exchange.sendResponseHeaders(500, -1);
        } finally {
            exchange.close();
        }
    }

    private void page(HttpExchange exchange, String name) throws IOException {
        try (InputStream in = UiServer.class.getResourceAsStream("/stint/ui/" + name)) {
            if (in == null) {
                send(exchange, 404, "text/plain", "not found");
                return;
            }
            String type = name.endsWith(".html") ? "text/html" : name.endsWith(".js") ? "text/javascript" : "text/css";
            send(exchange, 200, type, new String(in.readAllBytes(), StandardCharsets.UTF_8));
        }
    }

    private static void send(HttpExchange exchange, int status, String type, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", type + "; charset=utf-8");
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        exchange.getResponseHeaders().set("X-Content-Type-Options", "nosniff");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
    }

    private JsonNode graph() {
        ChoreographyGraph graph = ChoreographyGraph.of(Definitions.load(paths), externals);
        ObjectNode json = JsonNodeFactory.instance.objectNode();
        ArrayNode nodes = json.putArray("nodes");
        graph.nodes().forEach(n -> nodes.addObject().put("id", n.id()).put("kind", n.kind().name().toLowerCase(Locale.ROOT)));
        ArrayNode edges = json.putArray("edges");
        graph.edges().forEach(e -> edges.addObject().put("from", e.from()).put("to", e.to())
                .put("kind", e.kind().name().toLowerCase(Locale.ROOT)));
        return json;
    }

    private JsonNode diagnostics() {
        Definitions definitions = Definitions.load(paths);
        List<Diagnostic> found = contract == null ? ChoreographyRules.lint(definitions, externals)
                : ContractVerifier.verify(Contract.load(contract), definitions);
        ObjectNode json = JsonNodeFactory.instance.objectNode();
        ArrayNode list = json.putArray("diagnostics");
        long errors = 0;
        for (Diagnostic d : found) {
            errors += d.severity() == Diagnostic.Severity.ERROR ? 1 : 0;
            list.addObject().put("rule", d.rule()).put("severity", d.severity().name().toLowerCase(Locale.ROOT))
                    .put("file", d.file()).put("line", d.line()).put("column", d.column()).put("message", d.message());
        }
        json.put("errors", errors).put("warnings", found.size() - errors);
        return json;
    }

    private Contract loaded() {
        return contract == null ? null : Contract.load(contract);
    }
}
