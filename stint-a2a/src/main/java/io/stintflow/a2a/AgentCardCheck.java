package io.stintflow.a2a;

import java.util.ArrayList;
import java.util.List;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * What {@code stint contract verify} asks of the card of a resident (SDD 4.8, RF7, CA6): a protocol version of the 1.x
 * line, the skill the contract names, and — when required — a signature. Only the presence of the signature is checked;
 * its cryptographic verification is not done here.
 */
public final class AgentCardCheck {

    public record Problem(String rule, String message) {
    }

    private AgentCardCheck() {
    }

    public static List<Problem> problems(JsonNode card, String skill, boolean requireSignature) {
        List<Problem> problems = new ArrayList<>();
        String version = card.path("protocolVersion").asText("");
        if (!version.startsWith("1.")) {
            problems.add(new Problem("card-protocol-unsupported", "the card speaks protocol "
                    + (version.isBlank() ? "(none)" : version) + ", and this engine speaks 1.x"));
        }
        boolean hasSkill = false;
        for (JsonNode s : card.path("skills")) {
            hasSkill |= skill.equals(s.path("id").asText());
        }
        if (!hasSkill) {
            problems.add(new Problem("card-skill-missing", "the card does not list the skill " + skill));
        }
        if (requireSignature && (!card.path("signatures").isArray() || card.path("signatures").isEmpty())) {
            problems.add(new Problem("card-unsigned", "the card carries no signature"));
        }
        return problems;
    }
}
