package io.stintflow.a2a;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.node.ObjectNode;

/** SDD 4.8, RF5, RF7, CA6: the card generated from the contract, and the card of a resident checked before it is trusted. */
class AgentCardTest {

    @Test
    void the_generated_card_names_the_skills_the_endpoint_the_version_and_push() {
        ObjectNode card = CardGenerator.generate("stint-architecture", URI.create("https://stint.example/a2a"),
                List.of("conflict-detected", "adr-drafted"), true);

        assertThat(card.path("name").asText()).isEqualTo("stint-architecture");
        assertThat(card.path("url").asText()).isEqualTo("https://stint.example/a2a");
        assertThat(card.path("protocolVersion").asText()).startsWith("1.");
        assertThat(card.path("capabilities").path("pushNotifications").asBoolean()).isTrue();
        assertThat(card.path("skills")).extracting(s -> s.path("id").asText()).containsExactly("conflict-detected", "adr-drafted");
    }

    @Test
    void a_good_card_has_no_problem() {
        ObjectNode card = CardGenerator.generate("ops-claw", URI.create("https://x/a2a"), List.of("triage-conflict"), true);
        card.putArray("signatures").addObject().put("signature", "abc");

        assertThat(AgentCardCheck.problems(card, "triage-conflict", true)).isEmpty();
    }

    @Test
    void a_protocol_version_the_client_does_not_speak_is_a_problem() {
        ObjectNode card = CardGenerator.generate("ops-claw", URI.create("https://x/a2a"), List.of("triage-conflict"), true);
        card.put("protocolVersion", "0.3.0");

        assertThat(AgentCardCheck.problems(card, "triage-conflict", false)).extracting(AgentCardCheck.Problem::rule)
                .containsExactly("card-protocol-unsupported");
    }

    @Test
    void a_missing_skill_a_missing_signature_when_required_and_no_push_are_problems() {
        ObjectNode card = CardGenerator.generate("ops-claw", URI.create("https://x/a2a"), List.of("other"), false);

        assertThat(AgentCardCheck.problems(card, "triage-conflict", true)).extracting(AgentCardCheck.Problem::rule)
                .containsExactlyInAnyOrder("card-skill-missing", "card-unsigned");
        assertThat(AgentCardCheck.problems(card, "other", false)).as("push is optional: polling is the fallback").isEmpty();
    }
}
