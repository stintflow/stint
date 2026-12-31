package io.stintflow.cli.analysis;

import java.util.Comparator;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;

/** A first {@code choreography: 1} document out of the definitions (SDD 4.1, RF3; format of SDD 4.2). */
public final class ContractDraft {

    private ContractDraft() {
    }

    public static ObjectNode of(Definitions definitions, Externals externals, String domain, String version) {
        Map<String, Set<String>> publishes = new TreeMap<>();
        Map<String, Set<String>> consumes = new TreeMap<>();
        for (Definitions.Definition definition : definitions.loaded()) {
            for (Definitions.Event event : definition.events()) {
                if (event.type() != null) {
                    (event.use() == Definitions.Use.EMIT ? publishes : consumes)
                            .computeIfAbsent(event.type(), k -> new TreeSet<>()).add(definition.id());
                }
            }
        }
        ObjectNode contract = JsonNodeFactory.instance.objectNode();
        contract.put("choreography", 1);
        contract.put("domain", domain);
        contract.put("version", version);
        ArrayNode published = contract.putArray("publishes");
        publishes.forEach((type, producers) -> {
            ObjectNode entry = published.addObject().put("type", type);
            producers.forEach(entry.putArray("producedBy")::add);
        });
        ArrayNode consumed = contract.putArray("consumes");
        consumes.forEach((type, consumers) -> {
            ObjectNode entry = consumed.addObject().put("type", type);
            if (!publishes.containsKey(type) && externals.declares(type)) {
                entry.put("from", "external");
            }
            consumers.forEach(entry.putArray("consumedBy")::add);
        });
        ArrayNode participants = contract.putArray("participants");
        definitions.loaded().stream().map(Definitions.Definition::id).distinct().sorted(Comparator.naturalOrder())
                .forEach(id -> participants.addObject().put("id", id).put("kind", "workflow"));
        return contract;
    }
}
