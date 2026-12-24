package io.stintflow.cli.contract;

import java.util.Map;
import java.util.Optional;
import java.util.Set;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * The JSON Schema a contract may use (SDD 4.2, sec. 8b). Comparing two arbitrary schemas is hard, so what the diff
 * does not understand is refused instead of silently called compatible.
 */
final class SchemaSubset {

    private static final Set<String> KEYWORDS = Set.of("$schema", "$id", "title", "description", "type", "properties",
            "required", "items", "enum", "additionalProperties", "format");

    private SchemaSubset() {
    }

    /** What is wrong with {@code data} under a schema of the subset; empty when it satisfies it. */
    static java.util.List<String> validate(JsonNode schema, JsonNode data, String path) {
        java.util.List<String> problems = new java.util.ArrayList<>();
        if (schema == null || schema.isMissingNode()) {
            return problems;
        }
        String type = schema.path("type").asText("");
        boolean ok = switch (type) {
            case "object" -> data.isObject();
            case "array" -> data.isArray();
            case "string" -> data.isTextual();
            case "integer" -> data.isIntegralNumber();
            case "number" -> data.isNumber();
            case "boolean" -> data.isBoolean();
            case "null" -> data.isNull();
            default -> true;
        };
        if (!ok) {
            problems.add(path + " is " + data.getNodeType().name().toLowerCase() + ", " + type + " is expected");
            return problems;
        }
        if (schema.has("enum")) {
            boolean listed = false;
            for (JsonNode value : schema.get("enum")) {
                listed |= value.equals(data);
            }
            if (!listed) {
                problems.add(path + " is not one of the accepted values");
            }
        }
        if (data.isObject()) {
            for (JsonNode name : schema.path("required")) {
                if (!data.has(name.asText())) {
                    problems.add(path + "." + name.asText() + " is required");
                }
            }
            for (Map.Entry<String, JsonNode> field : data.properties()) {
                JsonNode known = schema.path("properties").get(field.getKey());
                if (known != null) {
                    problems.addAll(validate(known, field.getValue(), path + "." + field.getKey()));
                } else if (schema.path("additionalProperties").isBoolean()
                        && !schema.path("additionalProperties").asBoolean()) {
                    problems.add(path + "." + field.getKey() + " is not allowed");
                } else if (schema.path("additionalProperties").isObject()) {
                    problems.addAll(validate(schema.get("additionalProperties"), field.getValue(),
                            path + "." + field.getKey()));
                }
            }
        }
        if (data.isArray() && schema.has("items")) {
            for (int i = 0; i < data.size(); i++) {
                problems.addAll(validate(schema.get("items"), data.get(i), path + "[" + i + "]"));
            }
        }
        return problems;
    }

    static Optional<String> check(JsonNode schema, String path) {
        if (schema == null || !schema.isObject()) {
            return Optional.of(path + " is not a schema object");
        }
        for (Map.Entry<String, JsonNode> entry : schema.properties()) {
            if (!KEYWORDS.contains(entry.getKey())) {
                return Optional.of(path + " uses '" + entry.getKey() + "', which is outside the supported subset");
            }
        }
        for (Map.Entry<String, JsonNode> property : schema.path("properties").properties()) {
            Optional<String> problem = check(property.getValue(), path + "." + property.getKey());
            if (problem.isPresent()) {
                return problem;
            }
        }
        if (schema.has("items")) {
            Optional<String> problem = check(schema.get("items"), path + "[]");
            if (problem.isPresent()) {
                return problem;
            }
        }
        JsonNode additional = schema.path("additionalProperties");
        return additional.isObject() ? check(additional, path + ".*") : Optional.empty();
    }
}
