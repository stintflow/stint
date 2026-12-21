package io.stintflow.cli.contract;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;

import io.stintflow.dsl.YamlLocationIndex;
import io.stintflow.spi.wire.StintEvents;

/**
 * A domain's published language, {@code choreography: 1} (SDD 4.2). Loading fails closed, like the bridge contract of
 * SDD 3c.5: an unknown key, a missing schema or a checkpoint without a way out refuses the whole document.
 */
public record Contract(String file, String domain, String version, Map<String, Fact> publishes,
        Map<String, Fact> consumes, Map<String, String> participants, String contentHash,
        Map<String, Integer> lines) {

    /**
     * @param schema the JSON Schema of the fact's {@code data}, or {@code null} when the contract promises no shape
     * @param from   the domain that publishes it, when it is not this one
     * @param by     the definitions that produce or consume it, when the contract says
     */
    public record Fact(String type, JsonNode schema, String from, List<String> by) {
    }

    /** A contract that does not load. */
    public static final class Invalid extends IllegalArgumentException {
        private final String file;
        private final int line;

        Invalid(String file, int line, String path, String problem) {
            super(path + ": " + problem);
            this.file = file;
            this.line = line;
        }

        public String file() {
            return file;
        }

        public int line() {
            return line;
        }
    }

    public int major() {
        return Integer.parseInt(version.substring(0, version.indexOf('.')));
    }

    public static Contract load(Path path) {
        return new Parser(path).parse();
    }

    private static final class Parser {

        private static final Pattern VERSION = Pattern.compile("\\d{1,4}\\.\\d{1,4}\\.\\d{1,4}");
        private static final Pattern NAME = Pattern.compile("[a-z0-9][a-z0-9._-]{0,62}");
        private static final Set<String> ROOT = Set.of("choreography", "domain", "version", "publishes", "consumes",
                "participants", "models", "checkpoints", "tests");
        private static final Set<String> KINDS = Set.of("workflow", "agent", "resident");
        private static final Set<String> ON_TIMEOUT = Set.of("deny", "escalate", "abort");
        private static final YAMLMapper YAML = new YAMLMapper();

        private final Path path;
        private final String file;
        private YamlLocationIndex locations = YamlLocationIndex.EMPTY;
        private final Map<String, Integer> lines = new LinkedHashMap<>();

        Parser(Path path) {
            this.path = path;
            this.file = path.toString().replace('\\', '/');
        }

        Contract parse() {
            JsonNode root;
            try {
                byte[] bytes = Files.readAllBytes(path);
                root = YAML.readTree(bytes);
                locations = YamlLocationIndex.build(bytes);
            } catch (IOException e) {
                throw invalid("", "$", "cannot be read as YAML: " + e.getMessage());
            }
            object(root, "", ROOT);
            if (root.path("choreography").asInt(0) != 1) {
                throw invalid("/choreography", "$.choreography", "the format is 1");
            }
            String domain = text(root, "", "domain", NAME, "a domain name");
            String version = text(root, "", "version", VERSION, "major.minor.patch");
            ObjectNode canonical = root.deepCopy();
            Map<String, Fact> publishes = facts(root, canonical, "publishes", "producedBy", false);
            Map<String, Fact> consumes = facts(root, canonical, "consumes", "consumedBy", true);
            Map<String, String> participants = participants(root);
            checkpoints(root);
            models(root);
            return new Contract(file, domain, version, publishes, consumes, participants, hash(canonical), lines);
        }

        private Invalid invalid(String pointer, String where, String problem) {
            Integer line = locations.lineOf(pointer);
            return new Invalid(file, line == null ? 1 : line, where, problem);
        }

        private int line(String pointer) {
            Integer line = locations.lineOf(pointer);
            return line == null ? 1 : line;
        }

        private static String where(String pointer) {
            return "$" + pointer.replace('/', '.');
        }

        private void object(JsonNode node, String pointer, Set<String> keys) {
            if (node == null || !node.isObject()) {
                throw invalid(pointer, where(pointer), "an object is expected");
            }
            node.fieldNames().forEachRemaining(name -> {
                if (!keys.contains(name)) {
                    throw invalid(pointer + "/" + name, where(pointer + "/" + name), "unknown key");
                }
            });
        }

        private String text(JsonNode node, String pointer, String key, Pattern form, String shape) {
            JsonNode value = node.path(key);
            if (!value.isTextual() || !form.matcher(value.asText()).matches()) {
                throw invalid(pointer + "/" + key, where(pointer + "/" + key), shape + " is expected");
            }
            return value.asText();
        }

        private List<JsonNode> list(JsonNode root, String key) {
            JsonNode node = root.path(key);
            List<JsonNode> items = new ArrayList<>();
            if (node.isMissingNode()) {
                return items;
            }
            if (!node.isArray()) {
                throw invalid("/" + key, "$." + key, "a list is expected");
            }
            node.forEach(items::add);
            return items;
        }

        private Map<String, Fact> facts(JsonNode root, ObjectNode canonical, String key, String by, boolean external) {
            Map<String, Fact> facts = new TreeMap<>();
            List<JsonNode> items = list(root, key);
            Set<String> allowed = external ? Set.of("type", "schema", "from", by) : Set.of("type", "schema", by);
            for (int i = 0; i < items.size(); i++) {
                JsonNode item = items.get(i);
                String pointer = "/" + key + "/" + i;
                object(item, pointer, allowed);
                String type = item.path("type").asText("");
                if (type.isBlank() || !item.path("type").isTextual()) {
                    throw invalid(pointer, where(pointer + "/type"), "a fact type is expected");
                }
                if (StintEvents.isReservedType(type) || type.startsWith(StintEvents.REVIEW_TYPE_PREFIX)) {
                    throw invalid(pointer + "/type", where(pointer + "/type"), type + " is reserved for the engine");
                }
                JsonNode schema = null;
                if (item.has("schema")) {
                    schema = schema(item.get("schema").asText(""), pointer + "/schema");
                    ((ObjectNode) canonical.get(key).get(i)).set("schema", schema);
                }
                List<String> definitions = new ArrayList<>();
                item.path(by).forEach(d -> definitions.add(d.asText()));
                String from = item.hasNonNull("from") ? item.get("from").asText() : null;
                if (facts.put(type, new Fact(type, schema, from, definitions)) != null) {
                    throw invalid(pointer, where(pointer + "/type"), type + " is declared twice");
                }
                lines.put(key + " " + type, line(pointer));
            }
            return facts;
        }

        /** A schema file next to the contract; nothing outside its directory is read. */
        private JsonNode schema(String reference, String pointer) {
            Path home = path.toAbsolutePath().normalize().getParent();
            Path target = home.resolve(reference).normalize();
            if (reference.isBlank() || !target.startsWith(home) || !Files.isRegularFile(target)) {
                throw invalid(pointer, where(pointer),
                        "a schema file under the contract's directory is expected, got '" + reference + "'");
            }
            JsonNode schema;
            try {
                schema = YAML.readTree(Files.readAllBytes(target));
            } catch (IOException e) {
                throw invalid(pointer, where(pointer), reference + " cannot be read: " + e.getMessage());
            }
            SchemaSubset.check(schema, "$").ifPresent(problem -> {
                throw invalid(pointer, where(pointer), reference + " " + problem);
            });
            return schema;
        }

        private Map<String, String> participants(JsonNode root) {
            Map<String, String> participants = new LinkedHashMap<>();
            List<JsonNode> items = list(root, "participants");
            for (int i = 0; i < items.size(); i++) {
                String pointer = "/participants/" + i;
                object(items.get(i), pointer, Set.of("id", "kind"));
                String id = items.get(i).path("id").asText("");
                String kind = items.get(i).path("kind").asText("");
                if (id.isBlank() || !KINDS.contains(kind) || participants.put(id, kind) != null) {
                    throw invalid(pointer, where(pointer), "a unique id and a kind (workflow, agent, resident)");
                }
                lines.put("participant " + id, line(pointer));
            }
            return participants;
        }

        /** Every human point says how long it waits and what happens then (SDD 4.2, wave 4 adjustment). */
        private void checkpoints(JsonNode root) {
            List<JsonNode> items = list(root, "checkpoints");
            for (int i = 0; i < items.size(); i++) {
                String pointer = "/checkpoints/" + i;
                JsonNode item = items.get(i);
                object(item, pointer, Set.of("id", "timeout", "onTimeout", "channel"));
                text(item, pointer, "id", NAME, "an id");
                try {
                    Duration.parse(item.path("timeout").asText(""));
                } catch (DateTimeParseException e) {
                    throw invalid(pointer, where(pointer + "/timeout"), "an ISO-8601 duration is required");
                }
                if (!ON_TIMEOUT.contains(item.path("onTimeout").asText(""))) {
                    throw invalid(pointer, where(pointer + "/onTimeout"), "deny, escalate or abort is required");
                }
            }
        }

        private void models(JsonNode root) {
            JsonNode models = root.path("models");
            if (models.isMissingNode()) {
                return;
            }
            if (!models.isObject() || !models.properties().stream().allMatch(e -> e.getValue().isTextual())) {
                throw invalid("/models", "$.models", "logical names mapped to configuration references");
            }
        }

        private static String hash(JsonNode canonical) {
            try {
                ObjectMapper mapper = new ObjectMapper().configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, true);
                Object tree = mapper.treeToValue(canonical, Object.class);
                return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                        .digest(mapper.writeValueAsString(tree).getBytes(StandardCharsets.UTF_8)));
            } catch (IOException | NoSuchAlgorithmException e) {
                throw new IllegalStateException("The contract could not be hashed", e);
            }
        }
    }
}
