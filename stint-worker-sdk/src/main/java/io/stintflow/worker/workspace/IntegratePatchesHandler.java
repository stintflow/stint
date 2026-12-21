package io.stintflow.worker.workspace;

import java.net.URI;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.stintflow.spi.BlobStore;
import io.stintflow.wire.Json;
import io.stintflow.worker.TaskContext;
import io.stintflow.worker.TaskHandler;

/**
 * The engine step {@code integrate-patches} (SDD 4.11, spec 4): input {@code {repo, base, writeScope, patches[{id,ref}],
 * acceptance?, frozen?, maxRetries?, workRoot?}}, output {@code {integrationRef, branch, head, applied, conflicts,
 * refused, tests}}. The patches go in the order of the plan, never the order they arrived in (8c). A write scope is
 * required: without one every patch is refused. The integration copy stays for the delivery checkpoint.
 */
public final class IntegratePatchesHandler implements TaskHandler {

    private final BlobStore blobs;

    public IntegratePatchesHandler(BlobStore blobs) {
        this.blobs = blobs;
    }

    @Override
    public CompletionStage<JsonNode> execute(TaskContext ctx) {
        try {
            return CompletableFuture.completedFuture(run(ctx.input()));
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    private JsonNode run(JsonNode input) {
        List<String> writeScope = strings(input.path("writeScope"));
        Path workRoot = Path.of(input.path("workRoot").asText(System.getProperty("java.io.tmpdir") + "/stint-integration"));
        Integration integration = Integration.open(Path.of(input.path("repo").asText()), input.path("base").asText(),
                workRoot, new Integration.Config(input.path("maxRetries").asInt(2), strings(input.path("acceptance")),
                        strings(input.path("frozen"))));
        ObjectNode out = Json.obj();
        ArrayNode applied = out.putArray("applied");
        ArrayNode conflicts = out.putArray("conflicts");
        ArrayNode refused = out.putArray("refused");
        try {
            for (JsonNode patch : input.path("patches")) {
                String id = patch.path("id").asText();
                byte[] bytes = blobs.get(URI.create(patch.path("ref").asText())).toCompletableFuture().join();
                Integration.Outcome outcome = integration.apply(id, bytes, writeScope);
                switch (outcome) {
                    case Integration.Applied a -> applied.add(a.id());
                    case Integration.Conflict c -> conflicts.addObject().put("id", c.id()).put("newBase", c.newBase())
                            .put("attempt", c.attempt()).put("escalate", c.escalate());
                    case Integration.Refused r -> refused.addObject().put("id", r.id()).put("reason", r.reason());
                    case Integration.TestsFailed t -> refused.addObject().put("id", t.id())
                            .put("reason", "the acceptance tests failed");
                }
            }
            Integration.Result result = integration.finish();
            out.put("integrationRef", result.dir().toString());
            out.put("branch", result.branch());
            out.put("head", result.head());
            out.putObject("tests").put("passed", result.testsPassed());
            return out;
        } catch (RuntimeException e) {
            integration.discard();
            throw e;
        }
    }

    private static List<String> strings(JsonNode array) {
        List<String> values = new ArrayList<>();
        array.forEach(n -> values.add(n.asText()));
        return values;
    }
}
