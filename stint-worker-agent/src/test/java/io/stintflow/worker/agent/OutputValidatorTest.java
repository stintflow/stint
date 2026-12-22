package io.stintflow.worker.agent;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;

import io.stintflow.wire.Json;

/** SDD 4.7, RF3: the harness validates the answer whatever the CLI did with the schema; a violation names the path, never a value. */
class OutputValidatorTest {

    private static JsonNode json(String text) {
        return Json.read(text.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    private static final JsonNode SCHEMA = json("""
            {"type":"object","required":["title","status"],"additionalProperties":false,
             "properties":{"title":{"type":"string"},
                           "status":{"enum":["proposed","accepted"]},
                           "count":{"type":"integer"},
                           "tags":{"type":"array","items":{"type":"string"}}}}""");

    @Test
    void a_conforming_answer_has_no_violation() {
        assertThat(OutputValidator.violations(SCHEMA,
                json("{\"title\":\"t\",\"status\":\"proposed\",\"count\":2,\"tags\":[\"a\"]}"))).isEmpty();
    }

    @Test
    void a_missing_field_a_wrong_type_an_unknown_field_and_a_value_out_of_the_enum_are_violations() {
        List<String> problems = OutputValidator.violations(SCHEMA,
                json("{\"title\":3,\"status\":\"SECRET-STATUS\",\"extra\":1,\"tags\":[1]}"));

        assertThat(problems).anyMatch(p -> p.contains("$.title") && p.contains("string"));
        assertThat(problems).anyMatch(p -> p.contains("$.status"));
        assertThat(problems).anyMatch(p -> p.contains("$.extra"));
        assertThat(problems).anyMatch(p -> p.contains("$.tags[0]"));
        assertThat(OutputValidator.violations(SCHEMA, json("{}"))).anyMatch(p -> p.contains("$.title is required"));
    }

    @Test
    void a_violation_never_carries_a_value_of_the_answer() {
        List<String> problems = OutputValidator.violations(SCHEMA, json("{\"title\":\"x\",\"status\":\"SECRET-STATUS\"}"));

        assertThat(String.join("|", problems)).doesNotContain("SECRET-STATUS");
    }

    @Test
    void the_answer_must_be_an_object_when_the_schema_says_so() {
        assertThat(OutputValidator.violations(SCHEMA, json("[1]"))).isNotEmpty();
        assertThat(OutputValidator.violations(SCHEMA, null)).isNotEmpty();
    }
}
