package io.stintflow.cli.ui;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.stintflow.cli.contract.AsyncApiExport;
import io.stintflow.cli.contract.Contract;
import io.stintflow.cli.contract.ContractDiff;

/**
 * The read-only views of the contract that the screens of the prototype ask for (SDD 4.4): the overview of participants,
 * the contract with the detail of each participant, the diff against an older one, and the exports. Everything is derived
 * from {@link Contract}; nothing here writes.
 */
final class UiViews {

    private static final JsonNodeFactory F = JsonNodeFactory.instance;

    private UiViews() {
    }

    /** What the header shows: where the definitions are and what this process is. */
    static JsonNode info(List<Path> paths, Path contract) {
        ObjectNode json = F.objectNode().put("version", "stint 0.1.0-SNAPSHOT").put("readOnly", true);
        paths.forEach(p -> json.withArray("paths").add(p.toString()));
        json.put("contract", contract == null ? null : contract.toString());
        return json;
    }

    /**
     * The "agents, MCP and A2A" screen: what is true of this build. The tools of {@code stint mcp}, the launchers that
     * exist, and the residents the contract declares. A server card or a peer that this process does not know is not shown.
     */
    static JsonNode agents(Contract contract) {
        ObjectNode json = F.objectNode();
        ArrayNode tools = json.putArray("mcpTools");
        io.stintflow.cli.mcp.McpServer.tools().forEach(t -> tools.addObject().put("name", t.get("name"))
                .put("description", t.get("description")));
        ArrayNode launchers = json.putArray("launchers");
        launchers.addObject().put("name", "local").put("state", "implemented")
                .put("description", "subprocess or docker run, used by simulate and by the tests");
        launchers.addObject().put("name", "aws").put("state", "not implemented")
                .put("description", "SQS, EventBridge Pipes and ECS RunTask (Fargate)");
        launchers.addObject().put("name", "kubernetes").put("state", "not implemented").put("description", "one Job per invoke");
        launchers.addObject().put("name", "eager (WorkerPool)").put("state", "tests only")
                .put("description", "a process kept up, for the tests and the ITs");
        ArrayNode residents = json.putArray("residents");
        if (contract != null) {
            contract.residents().forEach((id, r) -> {
                if (contract.participants().get(id) != null && contract.participants().get(id).equals("resident")) {
                    residents.addObject().put("id", id).put("card", r.card()).put("skill", r.skill())
                            .put("produces", r.produces());
                }
            });
        }
        return json;
    }

    static JsonNode overview(Contract contract) {
        ObjectNode json = F.objectNode();
        if (contract == null) {
            return F.nullNode();
        }
        ObjectNode counts = json.putObject("counts");
        ArrayNode rows = json.putArray("participants");
        contract.participants().forEach((id, kind) -> {
            counts.put(kind, counts.path(kind).asInt(0) + 1);
            ObjectNode row = rows.addObject().put("id", id).put("kind", kind).put("activation", activation(contract, id, kind));
            ArrayNode consumes = row.putArray("consumes");
            contract.consumes().values().stream().filter(f -> f.by().contains(id)).forEach(f -> consumes.add(f.type()));
            Contract.Resident resident = contract.residents().get(id);
            if (resident != null && resident.consumes() != null && !contains(consumes, resident.consumes())) {
                consumes.add(resident.consumes());
            }
            ArrayNode produces = row.putArray("produces");
            contract.publishes().values().stream().filter(f -> f.by().contains(id)).forEach(f -> produces.add(f.type()));
            Contract.Harness harness = contract.harness().get(id);
            row.put("runtime", harness != null ? String.join(", ", harness.runtimes())
                    : resident != null ? "a2a" : "");
        });
        return json;
    }

    private static boolean contains(ArrayNode list, String value) {
        for (JsonNode node : list) {
            if (node.asText().equals(value)) {
                return true;
            }
        }
        return false;
    }

    private static String activation(Contract contract, String id, String kind) {
        if (kind.equals("resident")) {
            return "resident";
        }
        Contract.Launch launch = contract.launch().get(id);
        return launch == null ? "lazy" : launch.activation().name().toLowerCase(Locale.ROOT);
    }

    static JsonNode contract(Contract contract) {
        if (contract == null) {
            return F.nullNode();
        }
        ObjectNode json = F.objectNode();
        json.put("domain", contract.domain()).put("version", contract.version()).put("hash", contract.contentHash());
        try {
            json.put("text", Files.readString(Path.of(contract.file())));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        ArrayNode publishes = json.putArray("publishes");
        contract.publishes().values().forEach(f -> {
            ObjectNode node = publishes.addObject().put("type", f.type()).put("schema", f.schema() != null);
            f.by().forEach(node.putArray("producedBy")::add);
        });
        ArrayNode consumes = json.putArray("consumes");
        contract.consumes().values().forEach(f -> {
            ObjectNode node = consumes.addObject().put("type", f.type()).put("from", f.from() == null ? "" : f.from());
            f.by().forEach(node.putArray("consumedBy")::add);
        });
        ArrayNode participants = json.putArray("participants");
        contract.participants().forEach((id, kind) -> participants.add(participant(contract, id, kind)));
        return json;
    }

    private static ObjectNode participant(Contract contract, String id, String kind) {
        ObjectNode node = F.objectNode().put("id", id).put("kind", kind).put("activation", activation(contract, id, kind));
        Contract.Launch launch = contract.launch().get(id);
        if (launch != null) {
            node.putObject("launch").put("budget", launch.budget()).put("prewarm", launch.prewarm());
        }
        Contract.Harness harness = contract.harness().get(id);
        if (harness != null) {
            ObjectNode h = node.putObject("harness");
            harness.runtimes().forEach(h.putArray("runtimes")::add);
            h.put("network", harness.network()).put("budget", harness.budget());
            h.put("model", harness.model());
            h.put("ceiling", harness.ceiling() == null ? null : harness.ceiling().wireName());
        }
        Contract.Tools tools = contract.tools().get(id);
        if (tools != null) {
            ObjectNode t = node.putObject("tools");
            tools.inline().forEach(t.putArray("inline")::add);
            tools.tasks().forEach(t.putArray("tasks")::add);
        }
        Contract.Resident resident = contract.residents().get(id);
        if (resident != null) {
            node.putObject("resident").put("protocol", resident.protocol()).put("card", resident.card())
                    .put("skill", resident.skill()).put("consumes", resident.consumes()).put("produces", resident.produces())
                    .put("ceiling", resident.ceiling() == null ? null : resident.ceiling().wireName());
        }
        List<Contract.HumanPoint> points = contract.humanPoints().getOrDefault(id, List.of());
        if (!points.isEmpty()) {
            ArrayNode list = node.putArray("humanPoints");
            points.forEach(p -> list.addObject().put("id", p.id()).put("on", p.on())
                    .put("timeout", p.timeout() == null ? null : p.timeout().toString()).put("onTimeout", p.onTimeout()));
        }
        List<Contract.Subagent> subagents = contract.orchestration().subagents().getOrDefault(id, List.of());
        if (!subagents.isEmpty()) {
            ArrayNode list = node.putArray("subagents");
            subagents.forEach(s -> list.addObject().put("id", s.id()).put("role", s.role()).put("runtime", s.runtime())
                    .put("maxCalls", s.maxCalls()));
        }
        Contract.Fanout fanout = contract.orchestration().fanout().get(id);
        if (fanout != null) {
            node.putObject("fanout").put("concurrency", fanout.concurrency()).put("join", fanout.join());
        }
        Contract.Escalation escalation = contract.orchestration().escalation().get(id);
        if (escalation != null) {
            node.putObject("escalation").put("when", escalation.when()).put("to", escalation.to())
                    .put("maxCalls", escalation.maxCalls());
        }
        return node;
    }

    /** The changes from {@code before} to {@code now}, or null when there is nothing to compare with. */
    static JsonNode diff(Contract before, Contract now) {
        if (before == null || now == null) {
            return F.nullNode();
        }
        ObjectNode json = F.objectNode().put("from", before.version()).put("to", now.version());
        ArrayNode changes = json.putArray("changes");
        for (ContractDiff.Change c : ContractDiff.between(before, now)) {
            changes.addObject().put("kind", c.kind().name().toLowerCase(Locale.ROOT)).put("path", c.path())
                    .put("message", c.message());
        }
        return json;
    }

    static JsonNode asyncApi(Contract contract) {
        return contract == null ? F.nullNode() : AsyncApiExport.of(contract);
    }

    /** The egress a resident needs; without the two destinations there is nothing honest to say, so it says what is missing. */
    static JsonNode openShell(Contract contract, String blobstore, String stint) {
        if (contract == null) {
            return F.nullNode();
        }
        ObjectNode json = F.objectNode();
        List<String> missing = new ArrayList<>();
        if (blobstore == null) {
            missing.add("--blobstore");
        }
        if (stint == null) {
            missing.add("--stint");
        }
        if (!missing.isEmpty()) {
            missing.forEach(json.putArray("missing")::add);
            return json;
        }
        json.put("version", 1).put("defaultEgress", "deny");
        ObjectNode residents = json.putObject("residents");
        for (Map.Entry<String, Contract.Resident> entry : contract.residents().entrySet()) {
            ArrayNode egress = residents.putObject(entry.getKey()).putArray("egress");
            egress.addObject().put("host", blobstore).put("purpose", "blobstore");
            egress.addObject().put("host", stint).put("purpose", "stint");
        }
        return json;
    }
}
