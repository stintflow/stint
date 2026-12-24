package io.stintflow.cli.mcp;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.PrintWriter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * The MCP server of SDD 4.3, JSON-RPC 2.0 on stdio, one message per line. It exposes the checks of the CLI as tools and
 * nothing else: every tool is the command it names, with its {@code --json} output returned verbatim, so an agent and a
 * person see the same bytes. Every tool is read only; none takes a place to write to.
 * <p>
 * Written by hand over Jackson (SDD 4.3, sec. 8a): the protocol surface needed is four methods, and an MCP library
 * would put reflection, a web stack and a native-image risk into a command-line tool.
 */
public final class McpServer {

    /** Runs one CLI invocation. */
    public interface Runner {
        Result run(String... args);
    }

    public record Result(int exit, String out, String err) {
    }

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final JsonNodeFactory F = JsonNodeFactory.instance;
    private static final String PROTOCOL = "2025-06-18";
    private static final Set<String> KNOWN = Set.of("2024-11-05", "2025-03-26", "2025-06-18");

    /** The tools this server offers, as name and description, for the page that lists them. */
    public static List<Map<String, String>> tools() {
        return TOOLS.stream().map(t -> Map.of("name", t.name(), "description", t.description())).toList();
    }

    private record Tool(String name, String description, Map<String, String> properties, List<String> required) {
    }

    private static final String PATHS = "array";
    private static final List<Tool> TOOLS = List.of(
            new Tool("lint", "Checks the choreography of the definitions: facts nobody listens to, listens nobody publishes, "
                    + "reserved types, cycles. Returns the diagnostics, each with a fixHint.",
                    props("paths", PATHS, "external", PATHS, "contract", "string"), List.of("paths")),
            new Tool("contract_extract", "Drafts the choreography contract (choreography: 1) out of the definitions.",
                    props("paths", PATHS, "domain", "string", "version", "string", "external", PATHS), List.of("paths")),
            new Tool("contract_verify", "Checks a contract against the definitions and lints the tests it declares.",
                    props("contract", "string", "paths", PATHS, "strict", "boolean"), List.of("contract", "paths")),
            new Tool("contract_diff", "Classifies what changed between two versions of a contract: breaking, compatible, "
                    + "or review (a test went away).", props("old", "string", "new", "string", "reviewed", "boolean"),
                    List.of("old", "new")),
            new Tool("graph", "Prints which definition produces and consumes each fact.",
                    props("paths", PATHS, "format", "string", "external", PATHS), List.of("paths")),
            new Tool("simulate", "Runs a chain in memory, every task answered by a fixture, and returns the timeline "
                    + "by chain id.", props("paths", PATHS, "start", "string", "input", "string", "event", "string",
                            "fixtures", "string"), List.of("paths")),
            new Tool("contract_test", "Runs the examples and chains the contract declares; lists the acceptance tests.",
                    props("contract", "string", "paths", PATHS, "participant", "string", "type", "string"),
                    List.of("contract", "paths")));

    private static Map<String, String> props(String... pairs) {
        Map<String, String> map = new LinkedHashMap<>();
        for (int i = 0; i < pairs.length; i += 2) {
            map.put(pairs[i], pairs[i + 1]);
        }
        return map;
    }

    private final Runner runner;

    public McpServer(Runner runner) {
        this.runner = runner;
    }

    /** Answers every line of {@code in} until it ends. */
    public void serve(BufferedReader in, PrintWriter out) throws IOException {
        String line;
        while ((line = in.readLine()) != null) {
            if (line.isBlank()) {
                continue;
            }
            ObjectNode answer = handle(line);
            if (answer != null) {
                out.print(JSON.writeValueAsString(answer) + "\n");
                out.flush();
            }
        }
    }

    private ObjectNode handle(String line) {
        JsonNode request;
        try {
            request = JSON.readTree(line);
        } catch (IOException e) {
            return error(null, -32700, "parse error");
        }
        if (request == null || !request.isObject() || !request.path("method").isTextual()) {
            return error(request == null ? null : request.get("id"), -32600, "invalid request");
        }
        JsonNode id = request.get("id");
        String method = request.get("method").asText();
        if (id == null) {
            return null;   // a notification is never answered
        }
        return switch (method) {
            case "initialize" -> result(id, initialize(request.path("params")));
            case "ping" -> result(id, F.objectNode());
            case "tools/list" -> result(id, list());
            case "tools/call" -> call(id, request.path("params"));
            default -> error(id, -32601, "method not found: " + method);
        };
    }

    private static ObjectNode initialize(JsonNode params) {
        ObjectNode result = F.objectNode();
        String asked = params.path("protocolVersion").asText("");
        result.put("protocolVersion", KNOWN.contains(asked) ? asked : PROTOCOL);
        result.putObject("capabilities").putObject("tools").put("listChanged", false);
        result.putObject("serverInfo").put("name", "stint").put("version", "0.1.0-SNAPSHOT");
        result.put("instructions", "Read-only checks of a Stint choreography. Run lint after every change to a definition; "
                + "each diagnostic carries a fixHint.");
        return result;
    }

    private static ObjectNode list() {
        ObjectNode result = F.objectNode();
        ArrayNode tools = result.putArray("tools");
        for (Tool tool : TOOLS) {
            ObjectNode node = tools.addObject().put("name", tool.name()).put("description", tool.description());
            ObjectNode schema = node.putObject("inputSchema").put("type", "object");
            ObjectNode properties = schema.putObject("properties");
            tool.properties().forEach((name, type) -> {
                ObjectNode property = properties.putObject(name).put("type", type);
                if (type.equals("array")) {
                    property.putObject("items").put("type", "string");
                }
            });
            ArrayNode required = schema.putArray("required");
            tool.required().forEach(required::add);
            schema.put("additionalProperties", false);
            node.putObject("annotations").put("readOnlyHint", true).put("destructiveHint", false)
                    .put("idempotentHint", true).put("openWorldHint", false);
        }
        return result;
    }

    private ObjectNode call(JsonNode id, JsonNode params) {
        String name = params.path("name").asText("");
        Tool tool = TOOLS.stream().filter(t -> t.name().equals(name)).findFirst().orElse(null);
        if (tool == null) {
            return error(id, -32602, "unknown tool: " + name);
        }
        JsonNode arguments = params.path("arguments");
        List<String> args;
        try {
            args = arguments(tool, arguments.isMissingNode() ? F.objectNode() : arguments);
        } catch (IllegalArgumentException e) {
            return result(id, content(e.getMessage(), true));
        }
        Result run = runner.run(args.toArray(String[]::new));
        // exit 1 is a finding, an answer; 2 and 3 are the tool failing to answer
        boolean failed = run.exit() >= 2;
        String text = failed ? (run.err().isBlank() ? run.out() : run.err() + run.out()) : run.out();
        return result(id, content(text, failed));
    }

    private static ObjectNode content(String text, boolean error) {
        ObjectNode result = F.objectNode();
        result.putArray("content").addObject().put("type", "text").put("text", text);
        result.put("isError", error);
        return result;
    }

    /** The command line a tool call stands for; the options come first, then the positional arguments. */
    private static List<String> arguments(Tool tool, JsonNode in) {
        for (String required : tool.required()) {
            if (in.path(required).isMissingNode() || in.path(required).isNull()
                    || (in.path(required).isArray() && in.path(required).isEmpty())) {
                throw new IllegalArgumentException(required + " is required");
            }
        }
        in.fieldNames().forEachRemaining(field -> {
            if (!tool.properties().containsKey(field)) {
                throw new IllegalArgumentException("unknown argument: " + field);
            }
        });
        List<String> args = new ArrayList<>();
        switch (tool.name()) {
            case "lint" -> {
                args.addAll(List.of("lint", "--json"));
                repeat(args, "--external", in.path("external"));
                option(args, "--contract", in.path("contract"));
                paths(args, in);
            }
            case "graph" -> {
                args.add("graph");
                option(args, "--format", in.path("format"));
                repeat(args, "--external", in.path("external"));
                paths(args, in);
            }
            case "contract_extract" -> {
                args.addAll(List.of("contract", "extract", "--json"));
                option(args, "--domain", in.path("domain"));
                option(args, "--version-number", in.path("version"));
                repeat(args, "--external", in.path("external"));
                paths(args, in);
            }
            case "contract_verify" -> {
                args.addAll(List.of("contract", "verify", "--json"));
                flag(args, "--strict", in.path("strict"));
                args.add(text(in, "contract"));
                paths(args, in);
            }
            case "contract_diff" -> {
                args.addAll(List.of("contract", "diff", "--json"));
                flag(args, "--reviewed", in.path("reviewed"));
                args.add(text(in, "old"));
                args.add(text(in, "new"));
            }
            case "contract_test" -> {
                args.addAll(List.of("contract", "test", "--json"));
                option(args, "--participant", in.path("participant"));
                option(args, "--type", in.path("type"));
                args.add(text(in, "contract"));
                paths(args, in);
            }
            case "simulate" -> {
                args.addAll(List.of("simulate", "--json"));
                option(args, "--start", in.path("start"));
                option(args, "--input", in.path("input"));
                option(args, "--event", in.path("event"));
                option(args, "--fixtures", in.path("fixtures"));
                paths(args, in);
            }
            default -> throw new IllegalArgumentException("unknown tool " + tool.name());
        }
        return args;
    }

    private static String text(JsonNode in, String field) {
        if (!in.path(field).isTextual()) {
            throw new IllegalArgumentException(field + " must be a string");
        }
        return in.get(field).asText();
    }

    private static void option(List<String> args, String flag, JsonNode value) {
        if (value.isMissingNode() || value.isNull()) {
            return;
        }
        if (!value.isTextual()) {
            throw new IllegalArgumentException(flag + " takes a string");
        }
        args.add(flag);
        args.add(value.asText());
    }

    private static void flag(List<String> args, String flag, JsonNode value) {
        if (value.asBoolean(false)) {
            args.add(flag);
        }
    }

    private static void repeat(List<String> args, String flag, JsonNode values) {
        if (values.isMissingNode() || values.isNull()) {
            return;
        }
        if (!values.isArray()) {
            throw new IllegalArgumentException(flag + " takes a list of strings");
        }
        values.forEach(v -> {
            args.add(flag);
            args.add(v.asText());
        });
    }

    private static void paths(List<String> args, JsonNode in) {
        JsonNode paths = in.path("paths");
        if (!paths.isArray() || paths.isEmpty() || !paths.valueStream().allMatch(JsonNode::isTextual)) {
            throw new IllegalArgumentException("paths must be a list of strings");
        }
        // a path that looks like an option would be read as one
        paths.forEach(p -> {
            if (p.asText().startsWith("-")) {
                throw new IllegalArgumentException("a path cannot start with '-': " + p.asText());
            }
            args.add(p.asText());
        });
    }

    private static ObjectNode result(JsonNode id, JsonNode result) {
        ObjectNode answer = F.objectNode();
        answer.put("jsonrpc", "2.0");
        answer.set("id", id);
        answer.set("result", result);
        return answer;
    }

    private static ObjectNode error(JsonNode id, int code, String message) {
        ObjectNode answer = F.objectNode();
        answer.put("jsonrpc", "2.0");
        answer.set("id", id == null ? F.nullNode() : id);
        answer.putObject("error").put("code", code).put("message", message);
        return answer;
    }
}
