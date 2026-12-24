package io.stintflow.a2a;

import java.net.URI;
import java.util.List;

import com.fasterxml.jackson.databind.node.ObjectNode;

import io.stintflow.wire.Json;

/** The Agent Card of a participant the Stint exposes, generated from the contract (SDD 4.8, RF5). */
public final class CardGenerator {

    /** The protocol version this implementation speaks. */
    public static final String PROTOCOL_VERSION = "1.0.0";

    private CardGenerator() {
    }

    public static ObjectNode generate(String name, URI url, List<String> skills, boolean pushNotifications) {
        ObjectNode card = Json.obj().put("name", name).put("description", "A Stint participant exposed over A2A")
                .put("url", url.toString()).put("protocolVersion", PROTOCOL_VERSION).put("version", "1");
        card.putObject("capabilities").put("pushNotifications", pushNotifications);
        card.putArray("defaultInputModes").add("application/json");
        card.putArray("defaultOutputModes").add("application/json");
        var list = card.putArray("skills");
        skills.forEach(id -> list.addObject().put("id", id).put("name", id).put("description", "Stint fact " + id));
        return card;
    }
}
