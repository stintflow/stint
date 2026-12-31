package io.stintflow.cli.poc;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;

import io.stintflow.a2a.A2aClient;
import io.stintflow.a2a.InputProvider;
import io.stintflow.a2a.ResidentHandler;
import io.stintflow.a2a.ResidentSpec;
import io.stintflow.cli.contract.Contract;
import io.stintflow.cli.simulate.Simulation;
import io.stintflow.spi.AuditLog;
import io.stintflow.spi.Sensitivity;
import io.stintflow.worker.TaskHandler;

/**
 * The PoC of Phase 4 (SDD S.19), the Stint side: a chain of definitions in which a task is answered by a resident agent over
 * A2A, and the human decision it waits for happens on the agent's side (a card in Telegram). The same call is behind
 * {@code stint poc run}, behind {@code stint ui --poc} and behind a program that calls {@link #run(Scenario)}.
 */
public final class Poc {

    private Poc() {
    }

    /**
     * What to run.
     *
     * @param workflows the definitions to register
     * @param contract  the contract that declares the residents (card, skill, ceiling, schema of what they produce)
     * @param start     the definition to start
     * @param input     its input, or {@code null}
     * @param fixtures  the answers of the tasks no resident takes, or {@code null}
     * @param residents resident id → the binding of its task and its bearer token
     * @param deadline  how long a human may take, per task
     * @param level     the sensitivity of the data the chain carries; the PoC uses synthetic data, so {@code internal}
     */
    public record Scenario(List<Path> workflows, Contract contract, String start, JsonNode input, Path fixtures,
            Map<String, Binding> residents, Duration deadline, Sensitivity level) {

        /** The task a resident answers, and the token of this contract and peer (never the token of the agent's own gateway). */
        public record Binding(String task, String bearer) {
            @Override
            public String toString() {
                return "Binding[task=" + task + ", bearer=" + (bearer == null ? "none" : "***") + "]";
            }
        }

        /**
         * Reads a scenario file. Paths in it are relative to the file. A token is never written in it: {@code tokenEnv} names
         * the environment variable that holds it, read through {@code env}.
         *
         * @throws IllegalArgumentException when the file is wrong, a resident is not in the contract or a token is not set
         */
        public static Scenario load(Path file, Function<String, String> env) {
            try {
                JsonNode root = new YAMLMapper().readTree(file.toFile());
                Path base = file.toAbsolutePath().getParent();
                List<Path> workflows = new ArrayList<>();
                root.path("workflows").forEach(w -> workflows.add(base.resolve(w.asText())));
                if (workflows.isEmpty()) {
                    throw new IllegalArgumentException(file + ": workflows is required");
                }
                if (!root.hasNonNull("contract") || !root.hasNonNull("start")) {
                    throw new IllegalArgumentException(file + ": contract and start are required");
                }
                Contract contract = Contract.load(base.resolve(root.get("contract").asText()));
                Map<String, Binding> residents = new LinkedHashMap<>();
                for (var entry : root.path("residents").properties()) {
                    if (!contract.residents().containsKey(entry.getKey())) {
                        throw new IllegalArgumentException(file + ": " + entry.getKey() + " is not a resident of the contract");
                    }
                    String task = entry.getValue().path("task").asText(null);
                    if (task == null) {
                        throw new IllegalArgumentException(file + ": resident " + entry.getKey() + " needs a task");
                    }
                    String bearer = null;
                    String name = entry.getValue().path("tokenEnv").asText(null);
                    if (name != null) {
                        bearer = env.apply(name);
                        if (bearer == null || bearer.isBlank()) {
                            throw new IllegalArgumentException("the environment variable " + name + " (the token of "
                                    + entry.getKey() + ") is not set");
                        }
                    }
                    residents.put(entry.getKey(), new Binding(task, bearer));
                }
                return new Scenario(workflows, contract, root.get("start").asText(),
                        root.hasNonNull("input") ? root.get("input") : null,
                        root.hasNonNull("fixtures") ? base.resolve(root.get("fixtures").asText()) : null, residents,
                        Duration.parse(root.path("deadline").asText("PT5M")),
                        Sensitivity.parse(root.path("sensitivity").asText("internal")).orElseThrow(
                                () -> new IllegalArgumentException(file + ": sensitivity must be internal, confidential or restricted")));
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    /** Runs the chain and returns its timeline (the one of {@code stint simulate}) with an {@code audit} of the residents' calls. */
    public static ObjectNode run(Scenario scenario) {
        List<AuditLog.AuditRecord> audit = new CopyOnWriteArrayList<>();
        AuditLog log = new AuditLog() {
            @Override
            public CompletionStage<Void> append(AuditRecord record) {
                audit.add(record);
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public CompletionStage<List<AuditRecord>> of(String instanceId) {
                return CompletableFuture.completedFuture(audit.stream().filter(r -> r.instanceId().equals(instanceId)).toList());
            }
        };
        Map<String, TaskHandler> handlers = new LinkedHashMap<>();
        A2aClient client = new A2aClient();
        scenario.residents().forEach((id, binding) -> {
            Contract.Resident resident = scenario.contract().residents().get(id);
            Contract.Fact produced = scenario.contract().publishes().get(resident.produces());
            ResidentSpec spec = new ResidentSpec(id, URI.create(resident.card()), resident.skill(),
                    produced == null ? null : produced.schema(),
                    resident.ceiling() == null ? Sensitivity.INTERNAL : resident.ceiling(), Duration.ofMillis(200), null,
                    binding.bearer());
            handlers.put(binding.task(), new ResidentHandler(spec, client, null, InputProvider.REMOTE, log));
        });
        ObjectNode timeline = Simulation.run(scenario.workflows(),
                new Simulation.Trigger(scenario.start(), scenario.input(), null), scenario.fixtures(),
                scenario.deadline().plusSeconds(10), new Simulation.Handlers(handlers, scenario.deadline(), scenario.level()));
        ArrayNode records = timeline.putArray("audit");
        audit.forEach(r -> {
            ObjectNode node = records.addObject().put("instanceId", r.instanceId()).put("kind", r.kind())
                    .put("route", r.route()).put("outcome", r.outcome()).put("at", r.at().toString());
            r.detail().forEach(node::put);
        });
        return timeline;
    }

}
