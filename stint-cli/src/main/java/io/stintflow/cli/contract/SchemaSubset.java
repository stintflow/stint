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
