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
import io.stintflow.spi.launch.Activation;
import io.stintflow.spi.wire.StintEvents;

/**
 * A domain's published language, {@code choreography: 1} (SDD 4.2). Loading fails closed, like the bridge contract of
 * SDD 3c.5: an unknown key, a missing schema or a checkpoint without a way out refuses the whole document.
 */
public record Contract(String file, String domain, String version, Map<String, Fact> publishes,
        Map<String, Fact> consumes, Map<String, String> participants, String contentHash,
        Map<String, Integer> lines, Tests tests, Map<String, Tools> tools, Map<String, JsonNode> scopes,
        Map<String, Launch> launch, Map<String, Harness> harness, Orchestration orchestration,
        Map<String, Resident> residents, Map<String, List<HumanPoint>> humanPoints) {

    /**
     * How a participant is brought up (SDD 4.6). Only what the contract states is here: a participant that says
     * nothing is lazy, with no budget of its own.
     *
     * @param budget how many may run at once, or 0 when the contract does not say
     * @param prewarm bring the next participant of the chain up while this one runs
     */
    public record Launch(Activation activation, int budget, boolean prewarm) {
    }

    /**
     * Where a participant waits for a person (SDD S.19, RF3). {@code timeout} and {@code onTimeout} may be missing: the verifier
     * refuses a point without them (CA4), so that the file still loads and says what is wrong.
     *
     * @param on        plan, delivery, uncertainty or consultant
     * @param timeout   how long it waits, or {@code null}
     * @param onTimeout deny, escalate or abort, or {@code null}
     */
    public record HumanPoint(String id, String on, java.time.Duration timeout, String onTimeout) {
        public static final List<String> ON = List.of("plan", "delivery", "uncertainty", "consultant");
        public static final List<String> EXITS = List.of("deny", "escalate", "abort");
    }

    /**
     * A participant that is always up and spoken to over A2A (SDD 4.8, RF1). Every field may be {@code null} on a participant
     * that is not a resident: the verifier then reports the keys as misplaced.
     *
     * @param produces the type of the fact it answers with; its schema is the one of the {@code publishes} entry the verifier checks
     * @param ceiling  the highest level of data it may receive, or {@code null}
     */
    public record Resident(String protocol, String card, String skill, String consumes, String produces,
            io.stintflow.spi.Sensitivity ceiling) {
    }

    /**
     * What a parent agent delegates (SDD 4.9): subagents of depth 1, fan-out and escalation, by participant id.
     */
    public record Orchestration(Map<String, List<Subagent>> subagents, Map<String, Fanout> fanout,
            Map<String, Escalation> escalation) {
        public static final Orchestration NONE = new Orchestration(Map.of(), Map.of(), Map.of());
    }

    /** @param nested the subagent declares subagents of its own (the lint refuses it: depth is 1) */
    public record Subagent(String id, String role, String runtime, String model, List<String> tools,
            io.stintflow.spi.Sensitivity ceiling, long budget, int maxCalls, JsonNode schema, boolean nested) {
    }

    /** @param join {@code all}, {@code any} or {@code quorum(n)} */
    public record Fanout(int concurrency, String join) {
    }

    /** @param when attemptsExhausted or uncertainty */
    public record Escalation(String when, String to, int maxCalls, String checkpoint) {
    }

    /**
     * What the harness of an agent participant runs (SDD 4.7, RF1).
     *
     * @param runtimes the CLIs it may run on, most preferred first
     * @param model    a configuration reference (never a fixed model name), or {@code null}
     * @param network  {@code none} (the default) or {@code open}
     * @param ceiling  the highest level of data it may receive, or {@code null} when the contract does not say
     */
    public record Harness(List<String> runtimes, String model, String network, io.stintflow.spi.Sensitivity ceiling,
            long budget) {
        public static final List<String> RUNTIMES = List.of("claude-code", "codex", "copilot", "opencode",
                "openai-compatible");
    }

    /**
     * The tools of a participant (SDD 4.5). {@code inline} are fast ones inside the participant ({@code read},
     * {@code write(glob)}, {@code shell(prefix)}, {@code url(pattern)}, {@code mcp:name}); {@code tasks} are steps of
     * the engine, never handed to the agent as tools.
     */
    public record Tools(List<String> inline, List<String> tasks) {

        public static final Tools NONE = new Tools(List.of(), List.of());
    }

    /**
     * The tests a contract declares (SDD 4.10). {@code given} is the content of the file the contract points at, read
     * when the contract loads, so the hash covers what the test feeds and not only its name.
     *
     * @param fixtures the file that says what each task answers, or {@code null}
     */
    public record Tests(String fixtures, List<Example> examples, List<Chain> chains, List<Acceptance> acceptance) {

        public static final Tests NONE = new Tests(null, List.of(), List.of(), List.of());

        /** One participant, fed with {@code given}; what it produces must satisfy the schema and every jq assertion. */
        public record Example(String participant, String givenFile, JsonNode given, boolean schema, List<String> jq,
                int line) {
        }

        /** A fact or a start sets a chain off; the listed types must all be published within {@code within}. */
        public record Chain(String givenFile, JsonNode given, List<String> expect, Duration within, int line) {
        }

        /** What the harness (SDD 4.7) runs for an agent, red before green. */
        public record Acceptance(String participant, String tdd, String run, int line) {
        }
    }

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
                "participants", "models", "checkpoints", "tests", "scopes");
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
            Map<String, Tools> tools = new LinkedHashMap<>();
            Map<String, Launch> launch = new LinkedHashMap<>();
            Map<String, Harness> harness = new LinkedHashMap<>();
            Map<String, List<Subagent>> subagents = new LinkedHashMap<>();
            Map<String, Fanout> fanout = new LinkedHashMap<>();
            Map<String, Escalation> escalation = new LinkedHashMap<>();
            Map<String, Resident> residents = new LinkedHashMap<>();
            Map<String, List<HumanPoint>> humanPoints = new LinkedHashMap<>();
            Map<String, String> participants = participants(root, canonical, tools, launch, harness, subagents, fanout,
                    escalation, residents, humanPoints);
            Map<String, JsonNode> scopes = scopes(root);
            checkpoints(root);
            models(root);
            Tests tests = tests(root, canonical);
            return new Contract(file, domain, version, publishes, consumes, participants, hash(canonical), lines, tests, tools, scopes, launch, harness,
                    new Orchestration(subagents, fanout, escalation), residents, humanPoints);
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

        private Map<String, String> participants(JsonNode root, ObjectNode canonical, Map<String, Tools> tools,
                Map<String, Launch> launch, Map<String, Harness> harness, Map<String, List<Subagent>> subagents,
                Map<String, Fanout> fanout, Map<String, Escalation> escalation, Map<String, Resident> residents,
                Map<String, List<HumanPoint>> humanPoints) {
            Map<String, String> participants = new LinkedHashMap<>();
            List<JsonNode> items = list(root, "participants");
            for (int i = 0; i < items.size(); i++) {
                String pointer = "/participants/" + i;
                object(items.get(i), pointer, Set.of("id", "kind", "tools", "activation", "budget", "prewarm", "harness", "subagents", "fanout",
                        "escalation", "protocol", "card", "skill", "consumes", "produces", "ceiling", "humanPoints"));
                String id = items.get(i).path("id").asText("");
                String kind = items.get(i).path("kind").asText("");
                if (id.isBlank() || !KINDS.contains(kind) || participants.put(id, kind) != null) {
                    throw invalid(pointer, where(pointer), "a unique id and a kind (workflow, agent, resident)");
                }
                lines.put("participant " + id, line(pointer));
                boolean resident = items.get(i).path("activation").asText("").equals("resident");
                if (!resident && (items.get(i).has("activation") || items.get(i).has("budget") || items.get(i).has("prewarm"))) {
                    launch.put(id, launch(items.get(i), pointer));
                }
                if (resident || items.get(i).has("protocol") || items.get(i).has("card") || items.get(i).has("skill")
                        || items.get(i).has("produces") || items.get(i).has("ceiling") || items.get(i).has("consumes")) {
                    residents.put(id, resident(items.get(i), pointer, canonical.path("participants").path(i), kind.equals("resident")));
                }
                if (items.get(i).has("humanPoints")) {
                    humanPoints.put(id, humanPoints(items.get(i).get("humanPoints"), pointer + "/humanPoints"));
                }
                if (items.get(i).has("subagents")) {
                    subagents.put(id, subagents(items.get(i).get("subagents"), pointer + "/subagents",
                            canonical.path("participants").path(i).path("subagents")));
                }
                if (items.get(i).has("fanout")) {
                    fanout.put(id, fanout(items.get(i).get("fanout"), pointer + "/fanout"));
                }
                if (items.get(i).has("escalation")) {
                    escalation.put(id, escalation(items.get(i).get("escalation"), pointer + "/escalation"));
                }
                if (items.get(i).has("harness")) {
                    harness.put(id, harness(items.get(i).get("harness"), pointer + "/harness"));
                }
                if (items.get(i).has("tools")) {
                    tools.put(id, tools(items.get(i).get("tools"), pointer + "/tools"));
                }
            }
            return participants;
        }

        /** SDD S.19, RF3: the shape is checked here; the timeout and the way out being there is the verifier's rule (CA4). */
        private List<HumanPoint> humanPoints(JsonNode node, String pointer) {
            if (!node.isArray()) {
                throw invalid(pointer, where(pointer), "a list of human points is expected");
            }
            List<HumanPoint> points = new ArrayList<>();
            Set<String> ids = new java.util.HashSet<>();
            for (int i = 0; i < node.size(); i++) {
                JsonNode item = node.get(i);
                String at = pointer + "/" + i;
                object(item, at, Set.of("id", "on", "timeout", "onTimeout"));
                String id = item.path("id").asText("");
                if (id.isBlank() || !ids.add(id)) {
                    throw invalid(at + "/id", where(at + "/id"), "a unique id is expected for the human point");
                }
                String on = item.path("on").asText("");
                if (!HumanPoint.ON.contains(on)) {
                    throw invalid(at + "/on", where(at + "/on"), "plan, delivery, uncertainty or consultant is expected");
                }
                java.time.Duration timeout = null;
                if (item.has("timeout")) {
                    try {
                        timeout = java.time.Duration.parse(item.get("timeout").asText(""));
                    } catch (java.time.format.DateTimeParseException e) {
                        throw invalid(at + "/timeout", where(at + "/timeout"), "an ISO-8601 duration is expected, like PT30M");
                    }
                    if (timeout.isZero() || timeout.isNegative()) {
                        throw invalid(at + "/timeout", where(at + "/timeout"), "a duration above zero is expected");
                    }
                }
                String exit = item.has("onTimeout") ? item.get("onTimeout").asText("") : null;
                if (exit != null && !HumanPoint.EXITS.contains(exit)) {
                    throw invalid(at + "/onTimeout", where(at + "/onTimeout"), "deny, escalate or abort is expected");
                }
                points.add(new HumanPoint(id, on, timeout, exit));
            }
            return points;
        }

        /** SDD 4.8, RF1: fail closed on a resident the engine could not talk to; a misplaced block is the verifier's to report. */
        private Resident resident(JsonNode item, String pointer, JsonNode canonicalItem, boolean isResident) {
            String protocol = item.path("protocol").asText(null);
            if (isResident) {
                if (!"a2a".equals(protocol)) {
                    throw invalid(pointer + "/protocol", where(pointer + "/protocol"), "a resident speaks a2a");
                }
                for (String key : List.of("card", "skill", "consumes")) {
                    if (!item.path(key).isTextual() || item.get(key).asText().isBlank()) {
                        throw invalid(pointer + "/" + key, where(pointer + "/" + key), "a resident needs its " + key);
                    }
                }
                if (!item.path("produces").isObject()) {
                    throw invalid(pointer + "/produces", where(pointer + "/produces"), "a resident needs what it produces");
                }
                if (!"resident".equals(item.path("activation").asText(""))) {
                    throw invalid(pointer + "/activation", where(pointer + "/activation"), "a resident is activated as resident");
                }
            }
            String produces = null;
            if (item.has("produces")) {
                object(item.get("produces"), pointer + "/produces", Set.of("type", "schema"));
                produces = item.get("produces").path("type").asText(null);
                if (isResident && (produces == null || !item.get("produces").has("schema"))) {
                    throw invalid(pointer + "/produces", where(pointer + "/produces"),
                            "a resident produces a type with a schema, so that its answer can be validated");
                }
                if (item.get("produces").has("schema")) {
                    JsonNode schema = schema(item.get("produces").get("schema").asText(""), pointer + "/produces/schema");
                    if (canonicalItem.path("produces") instanceof ObjectNode node) {
                        node.set("schema", schema);
                    }
                }
            }
            io.stintflow.spi.Sensitivity ceiling = null;
            if (item.has("ceiling")) {
                ceiling = io.stintflow.spi.Sensitivity.parse(item.get("ceiling").asText("")).orElseThrow(() -> invalid(
                        pointer + "/ceiling", where(pointer + "/ceiling"),
                        "internal, confidential or restricted is expected for the ceiling of a resident"));
            }
            return new Resident(protocol, item.path("card").asText(null), item.path("skill").asText(null),
                    item.path("consumes").asText(null), produces, ceiling);
        }

        /** SDD 4.9, RF1: the subagents of an agent; depth beyond 1 is parsed and refused by the lint. */
        private List<Subagent> subagents(JsonNode node, String pointer, JsonNode canonicalList) {
            if (!node.isArray()) {
                throw invalid(pointer, where(pointer), "a list of subagents is expected");
            }
            List<Subagent> list = new ArrayList<>();
            Set<String> ids = new java.util.HashSet<>();
            for (int i = 0; i < node.size(); i++) {
                JsonNode item = node.get(i);
                String at = pointer + "/" + i;
                object(item, at, Set.of("id", "role", "runtime", "model", "tools", "ceiling", "budget", "maxCalls", "produces",
                        "subagents"));
                String id = item.path("id").asText("");
                if (id.isBlank() || !ids.add(id)) {
                    throw invalid(at + "/id", where(at + "/id"), "a unique id is expected");
                }
                String role = item.path("role").asText("");
                String runtime = item.path("runtime").asText("");
                if (role.isBlank() || runtime.isBlank()) {
                    throw invalid(at, where(at), "a role and a runtime are expected");
                }
                List<String> tools = new ArrayList<>();
                if (!item.path("tools").isArray()) {
                    throw invalid(at + "/tools", where(at + "/tools"), "a list of tools is expected");
                }
                item.get("tools").forEach(t -> tools.add(t.asText()));
                if (!item.path("maxCalls").isInt() || item.get("maxCalls").asInt() < 1) {
                    throw invalid(at + "/maxCalls", where(at + "/maxCalls"), "a whole number of at least 1 is expected");
                }
                long budget = 0;
                if (item.has("budget")) {
                    if (!item.get("budget").isIntegralNumber() || item.get("budget").asLong() < 1) {
                        throw invalid(at + "/budget", where(at + "/budget"), "a whole number of at least 1 is expected");
                    }
                    budget = item.get("budget").asLong();
                }
                io.stintflow.spi.Sensitivity ceiling = null;
                if (item.has("ceiling")) {
                    ceiling = io.stintflow.spi.Sensitivity.parse(item.get("ceiling").asText("")).orElseThrow(() -> invalid(
                            at + "/ceiling", where(at + "/ceiling"), "internal, confidential or restricted is expected"));
                }
                JsonNode schema = null;
                if (item.has("produces")) {
                    object(item.get("produces"), at + "/produces", Set.of("schema"));
                    schema = schema(item.get("produces").path("schema").asText(""), at + "/produces/schema");
                    if (canonicalList.path(i).path("produces") instanceof ObjectNode produces) {
                        produces.set("schema", schema);
                    }
                }
                list.add(new Subagent(id, role, runtime, item.path("model").asText(null), tools, ceiling, budget,
                        item.get("maxCalls").asInt(), schema, item.has("subagents")));
            }
            return list;
        }

        /** SDD 4.9, RF4. */
        private Fanout fanout(JsonNode node, String pointer) {
            object(node, pointer, Set.of("concurrency", "join"));
            if (!node.path("concurrency").isInt() || node.get("concurrency").asInt() < 1) {
                throw invalid(pointer + "/concurrency", where(pointer + "/concurrency"),
                        "a whole number of at least 1 is expected");
            }
            String join = node.path("join").asText("all");
            if (!join.matches("all|any|quorum\\([1-9][0-9]*\\)")) {
                throw invalid(pointer + "/join", where(pointer + "/join"), "all, any or quorum(n) is expected");
            }
            return new Fanout(node.get("concurrency").asInt(), join);
        }

        /** SDD 4.9, RF5. */
        private Escalation escalation(JsonNode node, String pointer) {
            object(node, pointer, Set.of("when", "to", "maxCalls", "checkpoint"));
            String when = node.path("when").asText("");
            if (!when.equals("attemptsExhausted") && !when.equals("uncertainty")) {
                throw invalid(pointer + "/when", where(pointer + "/when"), "attemptsExhausted or uncertainty is expected");
            }
            if (node.path("to").asText("").isBlank()) {
                throw invalid(pointer + "/to", where(pointer + "/to"), "the participant to escalate to is expected");
            }
            if (!node.path("maxCalls").isInt() || node.get("maxCalls").asInt() < 1) {
                throw invalid(pointer + "/maxCalls", where(pointer + "/maxCalls"), "a whole number of at least 1 is expected");
            }
            return new Escalation(when, node.get("to").asText(), node.get("maxCalls").asInt(),
                    node.has("checkpoint") ? node.get("checkpoint").asText() : null);
        }

        /** SDD 4.7: fail closed on a harness the engine could not run. */
        private Harness harness(JsonNode node, String pointer) {
            object(node, pointer, Set.of("runtimes", "model", "network", "ceiling", "budget"));
            List<String> runtimes = new ArrayList<>();
            if (!node.path("runtimes").isArray() || node.path("runtimes").isEmpty()) {
                throw invalid(pointer + "/runtimes", where(pointer + "/runtimes"), "a list of runtimes is expected");
            }
            for (JsonNode runtime : node.get("runtimes")) {
                if (!runtime.isTextual() || runtime.asText().isBlank()) {
                    throw invalid(pointer + "/runtimes", where(pointer + "/runtimes"), "a runtime name is expected");
                }
                runtimes.add(runtime.asText());
            }
            String model = null;
            if (node.has("model")) {
                if (!node.get("model").isTextual() || node.get("model").asText().isBlank()) {
                    throw invalid(pointer + "/model", where(pointer + "/model"), "a configuration reference is expected");
                }
                model = node.get("model").asText();
            }
            String network = node.path("network").asText("none");
            if (!network.equals("none") && !network.equals("open")) {
                throw invalid(pointer + "/network", where(pointer + "/network"), "none or open is expected");
            }
            io.stintflow.spi.Sensitivity ceiling = null;
            if (node.has("ceiling")) {
                ceiling = io.stintflow.spi.Sensitivity.parse(node.get("ceiling").asText("")).orElseThrow(() -> invalid(
                        pointer + "/ceiling", where(pointer + "/ceiling"), "internal, confidential or restricted is expected"));
            }
            long budget = 0;
            if (node.has("budget")) {
                if (!node.get("budget").isIntegralNumber() || node.get("budget").asLong() < 1) {
                    throw invalid(pointer + "/budget", where(pointer + "/budget"), "a whole number of at least 1 is expected");
                }
                budget = node.get("budget").asLong();
            }
            return new Harness(runtimes, model, network, ceiling, budget);
        }

        /** SDD 4.6: fail closed on a form the launcher would not understand. */
        private Launch launch(JsonNode item, String pointer) {
            Activation activation = Activation.LAZY;
            if (item.has("activation")) {
                activation = Activation.parse(item.get("activation").asText("")).orElseThrow(() -> invalid(
                        pointer + "/activation", where(pointer + "/activation"), "lazy, warm or eager is expected"));
            }
            int budget = 0;
            if (item.has("budget")) {
                if (!item.get("budget").isInt() || item.get("budget").asInt() < 1) {
                    throw invalid(pointer + "/budget", where(pointer + "/budget"), "a whole number of at least 1 is expected");
                }
                budget = item.get("budget").asInt();
            }
            boolean prewarm = false;
            if (item.has("prewarm")) {
                String value = item.get("prewarm").asText("");
                if (!value.equals("next") && !value.equals("none")) {
                    throw invalid(pointer + "/prewarm", where(pointer + "/prewarm"), "next or none is expected");
                }
                prewarm = value.equals("next");
            }
            return new Launch(activation, budget, prewarm);
        }

        /** SDD 4.5: the shape is checked here; whether a tool is in the vocabulary is the verifier's rule. */
        private Tools tools(JsonNode node, String pointer) {
            object(node, pointer, Set.of("inline", "tasks"));
            List<String> inline = new ArrayList<>();
            List<String> tasks = new ArrayList<>();
            for (String key : List.of("inline", "tasks")) {
                JsonNode list = node.path(key);
                if (list.isMissingNode()) {
                    continue;
                }
                if (!list.isArray()) {
                    throw invalid(pointer + "/" + key, where(pointer + "/" + key), "a list is expected");
                }
                for (int i = 0; i < list.size(); i++) {
                    JsonNode item = list.get(i);
                    String at = pointer + "/" + key + "/" + i;
                    if (item.isTextual()) {
                        (key.equals("inline") ? inline : tasks).add(item.asText());
                    } else if (key.equals("inline") && item.isObject() && item.size() == 1
                            && item.path("mcp").isTextual()) {
                        inline.add("mcp:" + item.get("mcp").asText());
                    } else {
                        throw invalid(at, where(at), "a tool as text (or {mcp: name}) is expected");
                    }
                }
            }
            return new Tools(inline, tasks);
        }

        /** SDD 4.5, RF3: the scope of each task, read by the handler; the keys are checked against the tasks by verify. */
        private Map<String, JsonNode> scopes(JsonNode root) {
            Map<String, JsonNode> scopes = new TreeMap<>();
            JsonNode node = root.path("scopes");
            if (node.isMissingNode()) {
                return scopes;
            }
            object(node, "/scopes", Set.copyOf(iterable(node.fieldNames())));
            node.fields().forEachRemaining(entry -> {
                if (!entry.getValue().isObject()) {
                    throw invalid("/scopes/" + entry.getKey(), where("/scopes/" + entry.getKey()), "an object is expected");
                }
                scopes.put(entry.getKey(), entry.getValue());
                lines.put("scope " + entry.getKey(), line("/scopes/" + entry.getKey()));
            });
            return scopes;
        }

        private static List<String> iterable(java.util.Iterator<String> names) {
            List<String> out = new ArrayList<>();
            names.forEachRemaining(out::add);
            return out;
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

        private static final Set<String> TESTS = Set.of("fixtures", "examples", "chains", "acceptance");
        private static final Set<String> TDD = Set.of("required", "optional");

        private Tests tests(JsonNode root, ObjectNode canonical) {
            JsonNode node = root.path("tests");
            if (node.isMissingNode()) {
                return Tests.NONE;
            }
            object(node, "/tests", TESTS);
            ObjectNode tests = (ObjectNode) canonical.get("tests");
            String fixtures = null;
            if (node.has("fixtures")) {
                fixtures = node.get("fixtures").asText("");
                tests.set("fixtures", data(fixtures, "/tests/fixtures"));
            }
            List<Tests.Example> examples = new ArrayList<>();
            List<JsonNode> items = list(node, "examples");
            for (int i = 0; i < items.size(); i++) {
                String pointer = "/tests/examples/" + i;
                JsonNode item = items.get(i);
                object(item, pointer, Set.of("participant", "given", "expect"));
                String participant = item.path("participant").asText("");
                if (participant.isBlank()) {
                    throw invalid(pointer, where(pointer + "/participant"), "a participant is expected");
                }
                JsonNode given = given(item, pointer);
                JsonNode expect = item.path("expect");
                object(expect, pointer + "/expect", Set.of("schema", "jq"));
                List<String> jq = new ArrayList<>();
                expect.path("jq").forEach(e -> jq.add(e.asText()));
                if (!expect.path("schema").asBoolean(false) && jq.isEmpty()) {
                    throw invalid(pointer + "/expect", where(pointer + "/expect"), "schema or jq is expected");
                }
                ((ObjectNode) tests.get("examples").get(i)).set("given", given);
                examples.add(new Tests.Example(participant, item.get("given").asText(), given,
                        expect.path("schema").asBoolean(false), jq, line(pointer)));
                lines.put("example " + i, line(pointer));
            }
            List<Tests.Chain> chains = new ArrayList<>();
            items = list(node, "chains");
            for (int i = 0; i < items.size(); i++) {
                String pointer = "/tests/chains/" + i;
                JsonNode item = items.get(i);
                object(item, pointer, Set.of("given", "expect", "within"));
                JsonNode given = given(item, pointer);
                List<String> expect = new ArrayList<>();
                item.path("expect").forEach(e -> expect.add(e.asText()));
                if (expect.isEmpty()) {
                    throw invalid(pointer + "/expect", where(pointer + "/expect"), "a list of fact types is expected");
                }
                Duration within = Duration.ofSeconds(10);
                if (item.has("within")) {
                    try {
                        within = Duration.parse(item.get("within").asText(""));
                    } catch (DateTimeParseException e) {
                        throw invalid(pointer, where(pointer + "/within"), "an ISO-8601 duration is required");
                    }
                }
                ((ObjectNode) tests.get("chains").get(i)).set("given", given);
                chains.add(new Tests.Chain(item.get("given").asText(), given, expect, within, line(pointer)));
            }
            List<Tests.Acceptance> acceptance = new ArrayList<>();
            items = list(node, "acceptance");
            for (int i = 0; i < items.size(); i++) {
                String pointer = "/tests/acceptance/" + i;
                JsonNode item = items.get(i);
                object(item, pointer, Set.of("participant", "tdd", "run"));
                if (!TDD.contains(item.path("tdd").asText("")) || item.path("run").asText("").isBlank()
                        || item.path("participant").asText("").isBlank()) {
                    throw invalid(pointer, where(pointer), "a participant, tdd (required or optional) and run");
                }
                acceptance.add(new Tests.Acceptance(item.get("participant").asText(), item.get("tdd").asText(),
                        item.get("run").asText(), line(pointer)));
                lines.put("acceptance " + i, line(pointer));
            }
            return new Tests(fixtures, examples, chains, acceptance);
        }

        /** What sets a test off: {@code {start, input}} to start a definition, or a fact {@code {type, data}}. */
        private JsonNode given(JsonNode item, String pointer) {
            if (!item.path("given").isTextual()) {
                throw invalid(pointer, where(pointer + "/given"), "a file under the contract's directory is expected");
            }
            JsonNode given = data(item.get("given").asText(), pointer + "/given");
            if (!given.isObject() || given.has("start") == given.has("type")) {
                throw invalid(pointer + "/given", where(pointer + "/given"), item.get("given").asText()
                        + " must hold either a start (and its input) or a fact (type and data)");
            }
            return given;
        }

        /** A file next to the contract, like a schema: nothing outside its directory is read. */
        private JsonNode data(String reference, String pointer) {
            Path home = path.toAbsolutePath().normalize().getParent();
            Path target = home.resolve(reference).normalize();
            if (reference.isBlank() || !target.startsWith(home) || !Files.isRegularFile(target)) {
                throw invalid(pointer, where(pointer),
                        "a file under the contract's directory is expected, got '" + reference + "'");
            }
            try {
                return YAML.readTree(Files.readAllBytes(target));
            } catch (IOException e) {
                throw invalid(pointer, where(pointer), reference + " cannot be read: " + e.getMessage());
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
