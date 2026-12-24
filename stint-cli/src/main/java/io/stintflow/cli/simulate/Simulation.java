package io.stintflow.cli.simulate;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import io.stintflow.cli.analysis.Definitions;
import io.stintflow.core.WorkflowDefinition;
import io.stintflow.core.WorkflowEngine;
import io.stintflow.core.WorkflowRegistry;
import io.stintflow.core.expr.JqExpressionEvaluator;
import io.stintflow.core.interpreter.TreeInterpreter;
import io.stintflow.core.trigger.DomainEventRouter;
import io.stintflow.core.trigger.ResumeReaction;
import io.stintflow.core.trigger.StartReaction;
import io.stintflow.core.trigger.TriggerBindings;
import io.stintflow.dsl.DslLoader;
import io.stintflow.dsl.LoadOptions;
import io.stintflow.inmemory.FilesystemBlobStore;
import io.stintflow.inmemory.InMemoryDomainEventBus;
import io.stintflow.inmemory.InMemoryEventPublisher;
import io.stintflow.inmemory.InMemoryStateStore;
import io.stintflow.inmemory.InMemoryTimerService;
import io.stintflow.spi.AdapterCapabilities;
import io.stintflow.spi.ErrorInfo;
import io.stintflow.spi.InstanceSnapshot;
import io.stintflow.spi.Lineage;
import io.stintflow.spi.TaskInvocation;
import io.stintflow.spi.TaskResult;
import io.stintflow.spi.TaskResultHandler;
import io.stintflow.spi.TaskTransport;
import io.stintflow.spi.WorkflowRef;
import io.stintflow.spi.wire.StintEvents;
import io.stintflow.worker.TaskContext;
import io.stintflow.worker.TaskFailure;
import io.stintflow.worker.TaskHandler;

/**
 * Runs a chain of definitions in memory (SDD 4.4, RF3): the engine, the in-memory state, timer and domain bus of
 * {@code stint-inmemory}, and a transport that answers every task from a fixture instead of a worker (RF4). Only the
 * definitions the chain reaches run; the others are registered and never start.
 */
public final class Simulation {

    private static final YAMLMapper YAML = new YAMLMapper();

    /** What to set the chain off with: a definition to start, or a fact published on the bus. */
    public record Trigger(String start, JsonNode input, JsonNode event) {
    }

    private final List<ObjectNode> steps = new CopyOnWriteArrayList<>();
    private final Map<String, String> instances = new LinkedHashMap<>();
    private final Set<String> missing = new TreeSet<>();
    private final AtomicLong sequence = new AtomicLong();

    /**
     * Tasks answered by a real handler instead of a fixture (SDD S.19): the handler of a resident agent, for one.
     *
     * @param byTask   the routing key of the task → what answers it
     * @param deadline how long an attempt may take: handed to the handler as the deadline of the task
     * @param level    the sensitivity of the data the chain carries, since a simulation has no policy to say it; {@code null} leaves it unsaid
     */
    public record Handlers(Map<String, TaskHandler> byTask, Duration deadline, io.stintflow.spi.Sensitivity level) {
        public static final Handlers NONE = new Handlers(Map.of(), Duration.ofMinutes(5), null);
    }

    private final Handlers handlers;

    private Simulation(Handlers handlers) {
        this.handlers = handlers;
    }

    public static ObjectNode run(List<Path> paths, Trigger trigger, Path fixtures, Duration timeout) {
        return run(paths, trigger, fixtures, timeout, Handlers.NONE);
    }

    public static ObjectNode run(List<Path> paths, Trigger trigger, Path fixtures, Duration timeout, Handlers handlers) {
        try {
            return new Simulation(handlers).execute(paths, trigger, fixtures == null ? Map.of() : readFixtures(fixtures), timeout);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static Map<String, JsonNode> readFixtures(Path file) throws IOException {
        Map<String, JsonNode> tasks = new LinkedHashMap<>();
        YAML.readTree(Files.readAllBytes(file)).path("tasks").properties()
                .forEach(e -> tasks.put(e.getKey(), e.getValue()));
        return tasks;
    }

    private ObjectNode execute(List<Path> paths, Trigger trigger, Map<String, JsonNode> fixtures, Duration timeout)
            throws IOException, InterruptedException {
        WorkflowRegistry registry = new WorkflowRegistry();
        DslLoader loader = new DslLoader();
        for (Path file : Definitions.sources(paths)) {
            byte[] bytes = Files.readAllBytes(file);
            JsonNode root = YAML.readTree(bytes);
            if (!root.has("document")) {
                continue;
            }
            WorkflowDefinition definition = loader.load(new ByteArrayInputStream(bytes), file.toString(), LoadOptions.STRICT);
            registry.register(definition);
        }

        Path blobs = Files.createTempDirectory("stint-simulate");
        try {
            InMemoryStateStore state = new InMemoryStateStore();
            InMemoryDomainEventBus bus = new InMemoryDomainEventBus();
            InMemoryEventPublisher publisher = new InMemoryEventPublisher();
            FixtureTransport transport = new FixtureTransport(fixtures);
            WorkflowEngine engine = new WorkflowEngine(registry, transport, state, new InMemoryTimerService(InstantSource.system()),
                    new FilesystemBlobStore(blobs), new TreeInterpreter(new JqExpressionEvaluator()), InstantSource.system(),
                    publisher, null);
            TriggerBindings bindings = new TriggerBindings(registry);
            bindings.bindDeclaredSchedules();
            new DomainEventRouter(List.of(new StartReaction(bindings, engine), new ResumeReaction(engine))).subscribeTo(bus);
            publisher.subscribe(fact -> {
                recordFact(fact, bindings);
                return bus.publish(fact);
            });

            if (trigger.start() != null) {
                WorkflowRef ref = find(registry, trigger.start());
                String id = engine.start(ref, trigger.input() == null ? JsonNodeFactory.instance.objectNode() : trigger.input());
                recordInstance(ref, id, null);
            } else {
                CloudEvent event = toEvent(trigger.event());
                recordFact(event, bindings);
                bus.publish(event).toCompletableFuture().join();
            }
            boolean settled = settle(state, timeout);
            return report(state, settled);
        } finally {
            try (var walk = Files.walk(blobs)) {
                walk.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
            }
        }
    }

    private static WorkflowRef find(WorkflowRegistry registry, String start) {
        String[] parts = start.split(":");
        for (WorkflowRef ref : registry.definitions().stream().map(WorkflowDefinition::ref).toList()) {
            if (ref.namespace().equals(parts[0]) && ref.name().equals(parts.length > 1 ? parts[1] : "")
                    && (parts.length < 3 || ref.version().equals(parts[2]))) {
                return ref;
            }
        }
        throw new IllegalArgumentException("no definition " + start);
    }

    private static CloudEvent toEvent(JsonNode event) {
        CloudEventBuilder builder = CloudEventBuilder.v1()
                .withId(event.path("id").asText(java.util.UUID.randomUUID().toString()))
                .withType(event.path("type").asText())
                .withSource(URI.create(event.path("source").asText("https://stint.local/simulate")))
                .withDataContentType("application/json")
                .withData(event.path("data").toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
        return builder.build();
    }

    private void recordFact(CloudEvent fact, TriggerBindings bindings) {
        Object chain = fact.getExtension(StintEvents.EXT_CHAIN_ID);
        ObjectNode step = step("fact", fact.getType(), chain == null ? null : chain.toString());
        step.put("id", fact.getId());
        if (fact.getData() != null) {
            try {
                step.set("data", new com.fasterxml.jackson.databind.ObjectMapper().readTree(fact.getData().toBytes()));
            } catch (IOException e) {
                step.put("data", new String(fact.getData().toBytes(), java.nio.charset.StandardCharsets.UTF_8));
            }
        }
        Object cause = fact.getExtension(StintEvents.EXT_CAUSATION_ID);
        if (cause != null) {
            step.put("causationId", cause.toString());
        }
        for (WorkflowRef target : bindings.targetsFor(fact)) {
            recordInstance(target, WorkflowEngine.triggeredInstanceId(target, fact), chain == null ? null : chain.toString());
        }
    }

    private synchronized void recordInstance(WorkflowRef ref, String id, String chain) {
        if (instances.putIfAbsent(id, ref.namespace() + ":" + ref.name()) == null) {
            step("instance", ref.namespace() + ":" + ref.name(), chain).put("instanceId", id);
        }
    }

    private ObjectNode step(String kind, String name, String chain) {
        ObjectNode step = JsonNodeFactory.instance.objectNode();
        step.put("seq", sequence.incrementAndGet());
        step.put("kind", kind);
        step.put("name", name);
        if (chain != null) {
            step.put("chainId", chain);
        }
        steps.add(step);
        return step;
    }

    /** Done when every instance seen is terminal and nothing new appeared for a moment. */
    private boolean settle(InMemoryStateStore state, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        int seen = -1;
        int quiet = 0;
        while (System.nanoTime() < deadline) {
            Thread.sleep(50);
            List<String> ids;
            synchronized (this) {
                ids = new ArrayList<>(instances.keySet());
            }
            boolean terminal = ids.stream().allMatch(id -> {
                InstanceSnapshot snapshot = load(state, id);
                return snapshot != null && switch (snapshot.status()) {
                    case COMPLETED, FAILED, ABORTED -> true;
                    default -> false;
                };
            });
            quiet = terminal && ids.size() == seen ? quiet + 1 : 0;
            seen = ids.size();
            if (quiet >= 4) {
                return true;
            }
        }
        return false;
    }

    private static InstanceSnapshot load(InMemoryStateStore state, String id) {
        try {
            return state.load(id).toCompletableFuture().get(5, TimeUnit.SECONDS).orElse(null);
        } catch (Exception e) {
            return null;
        }
    }

    private ObjectNode report(InMemoryStateStore state, boolean settled) {
        ObjectNode report = JsonNodeFactory.instance.objectNode();
        Map<String, String> chainOf = new LinkedHashMap<>();
        ArrayNode instanceList = report.putArray("instances");
        boolean allCompleted = true;
        for (Map.Entry<String, String> entry : instances.entrySet()) {
            InstanceSnapshot snapshot = load(state, entry.getKey());
            String status = snapshot == null ? "UNKNOWN" : snapshot.status().name();
            allCompleted &= status.equals("COMPLETED");
            if (snapshot != null && snapshot.chainId() != null) {
                chainOf.put(entry.getKey(), snapshot.chainId());
            }
            ObjectNode node = instanceList.addObject().put("id", entry.getKey()).put("definition", entry.getValue())
                    .put("status", status);
            if (chainOf.containsKey(entry.getKey())) {
                node.put("chainId", chainOf.get(entry.getKey()));
            }
            if (snapshot != null && snapshot.context() != null) {
                node.set("output", snapshot.context());
            }
        }
        Set<String> chains = new LinkedHashSet<>(chainOf.values());
        ArrayNode stepList = report.putArray("steps");
        // an instance is shown before its first task: the engine may dispatch it before the start call returns
        Map<String, Long> firstTask = new LinkedHashMap<>();
        steps.stream().filter(s -> s.get("kind").asText().equals("task"))
                .forEach(s -> firstTask.merge(s.get("instanceId").asText(), s.get("seq").asLong(), Math::min));
        java.util.function.ToDoubleFunction<ObjectNode> order = s -> {
            double seq = s.get("seq").asLong();
            Long task = s.get("kind").asText().equals("instance") ? firstTask.get(s.get("instanceId").asText()) : null;
            return task == null ? seq : Math.min(seq, task - 0.5);
        };
        List<ObjectNode> ordered = steps.stream().sorted(Comparator.comparingDouble(order)).toList();
        for (int i = 0; i < ordered.size(); i++) {
            ObjectNode step = ordered.get(i);
            step.put("seq", i + 1);
            if (!step.has("chainId") && step.has("instanceId") && chainOf.containsKey(step.get("instanceId").asText())) {
                step.put("chainId", chainOf.get(step.get("instanceId").asText()));
            }
            stepList.add(step);
        }
        ArrayNode chainList = report.putArray("chains");
        chains.forEach(chainList::add);
        ArrayNode missingList = report.putArray("missingFixtures");
        missing.forEach(missingList::add);
        report.put("settled", settled);
        report.put("ok", settled && allCompleted && missing.isEmpty());
        return report;
    }

    /** Answers each task from its fixture, on the invocation's chain, and records what was asked and answered. */
    private final class FixtureTransport implements TaskTransport {

        private final Map<String, JsonNode> fixtures;
        private volatile TaskResultHandler resultHandler;

        FixtureTransport(Map<String, JsonNode> fixtures) {
            this.fixtures = fixtures;
        }

        @Override
        public CompletionStage<Void> dispatch(TaskInvocation invocation) {
            String task = invocation.routingKey();
            TaskHandler handler = handlers.byTask().get(task);
            if (handler != null) {
                return viaHandler(handler, invocation);
            }
            JsonNode fixture = fixtures.get(task);
            String chain = invocation.lineage().chainId();
            ObjectNode step = step("task", task, chain);
            step.put("instanceId", invocation.workflowInstanceId());
            step.put("attempt", invocation.attempt());
            step.set("input", invocation.input());
            TaskResult result;
            if (fixture == null) {
                synchronized (Simulation.this) {
                    missing.add(task);
                }
                step.put("status", "FAILED").put("error", "no fixture for " + task);
                result = TaskResult.failed(invocation.correlationId(),
                        new ErrorInfo(ErrorInfo.StandardType.CONFIGURATION.uri(), 400, "no fixture", "no fixture for task " + task,
                                null, null));
            } else if (fixture.has("fail")) {
                step.put("status", "FAILED").put("error", fixture.get("fail").asText());
                result = TaskResult.failed(invocation.correlationId(), ErrorInfo.of(new IllegalStateException(fixture.get("fail").asText())));
            } else {
                step.put("status", "COMPLETED");
                step.set("output", fixture.path("output"));
                result = TaskResult.completed(invocation.correlationId(), fixture.path("output"));
            }
            TaskResult answer = result.withLineage(new Lineage(chain, invocation.correlationId(), null, null));
            return CompletableFuture.runAsync(() -> resultHandler.handle(answer));
        }

        /** A task a handler answers — slowly, perhaps: a human decides on the other side. The step is filled in when it ends. */
        private CompletionStage<Void> viaHandler(TaskHandler answerer, TaskInvocation invocation) {
            String task = invocation.routingKey();
            String chain = invocation.lineage().chainId();
            ObjectNode step = step("task", task, chain);
            step.put("instanceId", invocation.workflowInstanceId());
            step.put("attempt", invocation.attempt());
            step.set("input", invocation.input());
            step.put("via", "handler");
            TaskContext ctx = new TaskContext(invocation.taskId(), invocation.workflowInstanceId(), invocation.correlationId(),
                    invocation.attempt(), invocation.input(), invocation.definition(), chain, invocation.lineage(),
                    java.time.Instant.now().plus(handlers.deadline()),
                    invocation.sensitivity() != null ? invocation.sensitivity() : handlers.level(), null);
            Lineage lineage = new Lineage(chain, invocation.correlationId(), null, null);
            return CompletableFuture.runAsync(() -> {
                TaskResult result;
                try {
                    JsonNode output = answerer.execute(ctx).toCompletableFuture().join();
                    step.put("status", "COMPLETED");
                    step.set("output", output);
                    result = TaskResult.completed(invocation.correlationId(), output);
                } catch (java.util.concurrent.CompletionException e) {
                    ErrorInfo error = e.getCause() instanceof TaskFailure failure ? failure.toErrorInfo() : ErrorInfo.of(e.getCause());
                    step.put("status", "FAILED").put("error", String.valueOf(error.detail()));
                    result = TaskResult.failed(invocation.correlationId(), error);
                }
                resultHandler.handle(result.withLineage(lineage));
            });
        }

        @Override
        public void onResult(TaskResultHandler handler) {
            this.resultHandler = handler;
        }

        @Override
        public AdapterCapabilities capabilities() {
            return new AdapterCapabilities(AdapterCapabilities.DeliveryGuarantee.AT_LEAST_ONCE, true, Long.MAX_VALUE, null, true,
                    true);
        }
    }
}
