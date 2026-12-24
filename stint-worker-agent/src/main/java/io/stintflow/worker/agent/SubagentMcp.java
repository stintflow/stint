package io.stintflow.worker.agent;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.stintflow.wire.Json;

/**
 * The local MCP server of the harness that hands the subagents of a parent to it as tools {@code subagent:<id>} (SDD 4.9,
 * RF2): JSON-RPC 2.0, {@code initialize}, {@code tools/list} and {@code tools/call}. The transport (stdio lines) is the
 * caller's; a notification has no answer ({@code null}). A call the broker cannot serve answers with {@code isError}.
 */
public final class SubagentMcp {

    public static final String PREFIX = "subagent:";

    private final SubagentBroker broker;

    public SubagentMcp(SubagentBroker broker) {
        this.broker = broker;
    }

    public JsonNode handle(JsonNode request) {
        JsonNode id = request.get("id");
        if (id == null) {
            return null;
        }
        ObjectNode response = Json.obj();
        response.put("jsonrpc", "2.0");
        response.set("id", id);
        switch (request.path("method").asText()) {
            case "initialize" -> {
                ObjectNode result = response.putObject("result");
                result.put("protocolVersion", "2024-11-05");
                result.putObject("capabilities").putObject("tools");
                result.putObject("serverInfo").put("name", "stint-harness").put("version", "1");
            }
            case "tools/list" -> {
                ArrayNode tools = response.putObject("result").putArray("tools");
                for (SubagentSpec spec : broker.subagents()) {
                    ObjectNode tool = tools.addObject();
                    tool.put("name", PREFIX + spec.id());
                    tool.put("description", "Subagent " + spec.id() + " (" + spec.role() + ")");
                    tool.putObject("inputSchema").put("type", "object");
                }
            }
            case "tools/call" -> {
                String name = request.path("params").path("name").asText("");
                JsonNode answer = name.startsWith(PREFIX)
                        ? broker.call(name.substring(PREFIX.length()), request.path("params").path("arguments"))
                        : Json.obj().set("error", Json.obj().put("type", "unknown-subagent"));
                ObjectNode result = response.putObject("result");
                result.putArray("content").addObject().put("type", "text").put("text", answer.toString());
                result.put("isError", answer.has("error"));
            }
            default -> response.putObject("error").put("code", -32601).put("message", "method not found");
        }
        return response;
    }
}
