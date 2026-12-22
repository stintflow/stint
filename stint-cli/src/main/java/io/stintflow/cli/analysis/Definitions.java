package io.stintflow.cli.analysis;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.stream.Stream;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;

import io.stintflow.core.WorkflowDefinition;
import io.stintflow.core.model.DoNode;
import io.stintflow.core.model.EmitNode;
import io.stintflow.core.model.ForRunNode;
import io.stintflow.core.model.ListenNode;
import io.stintflow.core.model.TaskNode;
import io.stintflow.core.model.TryNode;
import io.stintflow.core.trigger.EventFilter;
import io.stintflow.dsl.DslLoader;
import io.stintflow.dsl.DslValidationException;
import io.stintflow.dsl.LoadOptions;
import io.stintflow.dsl.YamlLocationIndex;
import io.stintflow.spi.wire.StintEvents;

/** The workflow definitions found under a set of paths, loaded in STRICT mode (SDD 4.1, RF1). */
public record Definitions(List<Definition> loaded, List<Diagnostic> diagnostics) {

    /** How a definition touches a fact. {@code LISTEN} waits for it mid-flow; {@code START} is {@code schedule.on}. */
    public enum Use {
        EMIT, LISTEN, START
    }

    /** One place where a definition names a fact. {@code type} is {@code null} for a dynamic {@code emit}. */
    public record Event(Use use, String type, String definition, String file, int line, int column,
            List<Correlation> correlations) {
    }

    /** A {@code correlate.from} of a listen, as written, with where it is (SDD 4.2, RF3). */
    public record Correlation(String from, int line, int column) {
    }

    /**
     * @param schemas the {@code document.metadata.x-stint-events} of the definition (SDD 4.2, RF2): fact type to the
     *                schema file it declares, relative to the definition
     */
    public record Definition(String id, String namespace, String file, List<Event> events, Map<String, String> schemas,
            Integer concurrency, String join) {
    }

    private static final YAMLMapper YAML = new YAMLMapper();

    public static Definitions load(List<Path> paths) {
        DslLoader loader = new DslLoader();
        List<Definition> loaded = new ArrayList<>();
        List<Diagnostic> diagnostics = new ArrayList<>();
        Map<String, String> fileById = new LinkedHashMap<>();
        for (Path file : files(paths)) {
            read(loader, file, loaded, diagnostics, fileById);
        }
        return new Definitions(loaded, diagnostics);
    }

    /** The YAML files of the paths, each once, in a stable order. Build outputs are not sources. */
    public static List<Path> sources(List<Path> paths) {
        return files(paths);
    }

    private static List<Path> files(List<Path> paths) {
        TreeSet<String> found = new TreeSet<>();
        for (Path path : paths) {
            if (Files.isRegularFile(path)) {
                found.add(display(path));
                continue;
            }
            try (Stream<Path> walk = Files.walk(path)) {
                walk.filter(Files::isRegularFile)
                        .filter(p -> p.toString().endsWith(".yaml") || p.toString().endsWith(".yml"))
                        .filter(p -> !builtOutput(path.relativize(p)))
                        .forEach(p -> found.add(display(p)));
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
        return found.stream().map(Path::of).toList();
    }

    private static boolean builtOutput(Path relative) {
        for (Path segment : relative) {
            if (segment.toString().equals("target")) {
                return true;
            }
        }
        return false;
    }

    /** Relative to the working directory when under it, with forward slashes on every platform. */
    private static String display(Path path) {
        Path cwd = Path.of("").toAbsolutePath();
        Path absolute = path.toAbsolutePath().normalize();
        Path shown = absolute.startsWith(cwd) ? cwd.relativize(absolute) : path.normalize();
        return shown.toString().replace('\\', '/');
    }

    private static void read(DslLoader loader, Path file, List<Definition> loaded, List<Diagnostic> diagnostics,
            Map<String, String> fileById) {
        String name = file.toString().replace('\\', '/');
        byte[] bytes;
        try {
            bytes = Files.readAllBytes(file);
        } catch (IOException e) {
            diagnostics.add(error("load", name, 1, 1, "cannot read the file: " + e.getMessage()));
            return;
        }
        JsonNode root = null;
        YamlLocationIndex locations = YamlLocationIndex.EMPTY;
        try {
            root = YAML.readTree(bytes);
            locations = YamlLocationIndex.build(bytes);
        } catch (IOException e) {
            // invalid YAML: the loader below reports it
        }
        // contracts (SDD 4.2, 3c.5) live next to the definitions and are not workflows
        if (root != null && !root.has("document") && (root.has("choreography") || root.has("bridge"))) {
            return;
        }
        WorkflowDefinition definition;
        try {
            definition = loader.load(new ByteArrayInputStream(bytes), name, LoadOptions.STRICT);
        } catch (DslValidationException e) {
            for (DslValidationException.Violation violation : e.violations()) {
                boolean reserved = violation.pointer().endsWith("/emit/event/with/type")
                        && violation.message().contains("reserved");
                Position at = position(locations, violation.pointer());
                diagnostics.add(error(reserved ? "reserved-type" : "load", name,
                        violation.line() != null ? violation.line() : at.line(), at.column(), violation.message()));
            }
            return;
        } catch (RuntimeException e) {
            diagnostics.add(error("load", name, 1, 1, String.valueOf(e.getMessage())));
            return;
        }
        String id = definition.ref().namespace() + ":" + definition.ref().name();
        String versioned = id + ":" + definition.ref().version();
        String first = fileById.putIfAbsent(versioned, name);
        if (first != null) {
            Position at = position(locations, "/document/name");
            diagnostics.add(error("duplicate-definition", name, at.line(), at.column(),
                    versioned + " is already defined in " + first));
            return;
        }
        List<Event> events = new ArrayList<>();
        Collector collector = new Collector(id, name, root, locations, events);
        collector.starts(definition);
        collector.visit(definition.root());
        loaded.add(new Definition(id, definition.ref().namespace(), name, events,
                schemas(root, locations, name, diagnostics), metadata(root, "x-stint-concurrency", JsonNode::isInt, JsonNode::asInt),
                metadata(root, "x-stint-join", JsonNode::isTextual, JsonNode::asText)));
    }

    /** SDD 4.9: the first value of a {@code x-stint-*} metadata key anywhere in the definition, or {@code null}. */
    private static <T> T metadata(JsonNode node, String key, java.util.function.Predicate<JsonNode> is,
            java.util.function.Function<JsonNode, T> read) {
        if (node.has(key) && is.test(node.get(key))) {
            return read.apply(node.get(key));
        }
        for (JsonNode child : node) {
            T found = metadata(child, key, is, read);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    private static Map<String, String> schemas(JsonNode root, YamlLocationIndex locations, String file,
            List<Diagnostic> diagnostics) {
        Map<String, String> schemas = new LinkedHashMap<>();
        String pointer = "/document/metadata/x-stint-events";
        JsonNode declared = root.at(pointer);
        if (declared.isMissingNode()) {
            return schemas;
        }
        boolean valid = declared.isObject();
        for (var entry : declared.properties()) {
            JsonNode schema = entry.getValue().path("schema");
            valid &= schema.isTextual() && entry.getValue().size() == 1;
            schemas.put(entry.getKey(), schema.asText());
        }
        if (!valid) {
            Position at = position(locations, pointer);
            diagnostics.add(error("load", file, at.line(), at.column(),
                    "'x-stint-events' maps a fact type to {schema: <file>}"));
        }
        return schemas;
    }

    private static Diagnostic error(String rule, String file, int line, int column, String message) {
        return new Diagnostic(rule, Diagnostic.Severity.ERROR, file, line, column, message);
    }

    private record Position(int line, int column) {
    }

    /** The position of the value at {@code pointer}, or of its closest ancestor that the document has. */
    private static Position position(YamlLocationIndex locations, String pointer) {
        for (String p = pointer; p.startsWith("/"); p = p.substring(0, p.lastIndexOf('/'))) {
            Integer line = locations.lineOf(p);
            if (line != null) {
                return new Position(line, locations.columnOf(p));
            }
        }
        return new Position(1, 1);
    }

    private record Collector(String id, String file, JsonNode root, YamlLocationIndex locations, List<Event> events) {

        void starts(WorkflowDefinition definition) {
            if (definition.schedule() == null) {
                return;
            }
            List<EventFilter> filters = definition.schedule().on();
            for (int i = 0; i < filters.size(); i++) {
                String pointer = root.at("/schedule/on").has("one")
                        ? "/schedule/on/one/with/type"
                        : "/schedule/on/any/" + i + "/with/type";
                add(Use.START, filters.get(i).type(), pointer, List.of());
            }
        }

        void visit(TaskNode node) {
            switch (node) {
                case DoNode block -> block.tasks().forEach(this::visit);
                case TryNode attempt -> visit(attempt.task());
                // so does its request and its reminder: the loader refuses a hand-written emit of these types
                case EmitNode emit when !protocol(emit.declaredType()) ->
                        add(Use.EMIT, emit.declaredType(), emit.pointer() + "/emit/event/with/type", List.of());
                // a review's listen waits for the engine's own protocol, not for a fact of the choreography
                case ListenNode listen when listen.review() == null -> listen(listen);
                case ForRunNode ignored -> {
                }
                default -> {
                }
            }
        }

        private static boolean protocol(String type) {
            return type != null
                    && (StintEvents.isReservedType(type) || type.startsWith(StintEvents.REVIEW_TYPE_PREFIX));
        }

        private void listen(ListenNode listen) {
            JsonNode to = root.at(listen.pointer() + "/listen/to");
            String strategy = listen.strategy().name().toLowerCase(java.util.Locale.ROOT);
            for (int i = 0; i < listen.filters().size(); i++) {
                String filter = listen.pointer() + "/listen/to/" + strategy + (to.path(strategy).isArray() ? "/" + i : "");
                List<Correlation> correlations = new ArrayList<>();
                for (var entry : root.at(filter + "/correlate").properties()) {
                    Position at = position(locations, filter + "/correlate/" + entry.getKey() + "/from");
                    correlations.add(new Correlation(entry.getValue().path("from").asText(), at.line(), at.column()));
                }
                add(Use.LISTEN, listen.filters().get(i).type(), filter + "/with/type", correlations);
            }
        }

        private void add(Use use, String type, String pointer, List<Correlation> correlations) {
            Position at = position(locations, pointer);
            events.add(new Event(use, type, id, file, at.line(), at.column(), correlations));
        }
    }
}
