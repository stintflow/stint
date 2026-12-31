package io.stintflow.worker.agent;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * The harness checks the answer against the schema of the fact whatever the CLI did with it (SDD 4.7, RF3). The subset
 * is the one the contract accepts: type, enum, required, properties, additionalProperties, items. A violation names the
 * path and the rule, never a value: it travels in the error and may reach a log (CA5).
 */
public final class OutputValidator {

    private OutputValidator() {
    }

    public static List<String> violations(JsonNode schema, JsonNode data) {
        List<String> problems = new ArrayList<>();
        if (data == null || data.isMissingNode()) {
            problems.add("$ is missing");
            return problems;
        }
        check(schema, data, "$", problems);
        return problems;
    }

    private static void check(JsonNode schema, JsonNode data, String path, List<String> problems) {
        String type = schema.path("type").asText("");
        boolean typeOk = switch (type) {
            case "object" -> data.isObject();
            case "array" -> data.isArray();
            case "string" -> data.isTextual();
            case "integer" -> data.isIntegralNumber();
            case "number" -> data.isNumber();
            case "boolean" -> data.isBoolean();
            case "null" -> data.isNull();
            default -> true;
        };
        if (!typeOk) {
            problems.add(path + " is " + data.getNodeType().name().toLowerCase() + ", " + type + " is expected");
            return;
        }
        if (schema.has("enum")) {
            boolean found = false;
            for (JsonNode value : schema.get("enum")) {
                found |= value.equals(data);
            }
            if (!found) {
                problems.add(path + " is not one of the accepted values");
            }
        }
        if (data.isObject()) {
            for (JsonNode name : schema.path("required")) {
                if (!data.has(name.asText())) {
                    problems.add(path + "." + name.asText() + " is required");
                }
            }
            Iterator<Map.Entry<String, JsonNode>> fields = data.fields();
            while (fields.hasNext()) {
                Map.Entry<String, JsonNode> field = fields.next();
                JsonNode known = schema.path("properties").get(field.getKey());
                String at = path + "." + field.getKey();
                if (known != null) {
                    check(known, field.getValue(), at, problems);
                } else if (schema.path("additionalProperties").isBoolean() && !schema.path("additionalProperties").asBoolean()) {
                    problems.add(at + " is not allowed");
                } else if (schema.path("additionalProperties").isObject()) {
                    check(schema.get("additionalProperties"), field.getValue(), at, problems);
                }
            }
        }
        if (data.isArray() && schema.has("items")) {
            for (int i = 0; i < data.size(); i++) {
                check(schema.get("items"), data.get(i), path + "[" + i + "]", problems);
            }
        }
    }
}
