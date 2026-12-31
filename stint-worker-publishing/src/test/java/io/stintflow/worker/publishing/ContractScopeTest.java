package io.stintflow.worker.publishing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CompletionException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.fasterxml.jackson.databind.JsonNode;

import io.stintflow.spi.ErrorInfo;
import io.stintflow.spi.Lineage;
import io.stintflow.spi.Sensitivity;
import io.stintflow.spi.WorkflowRef;
import io.stintflow.wire.Json;
import io.stintflow.worker.TaskContext;
import io.stintflow.worker.TaskFailure;
import io.stintflow.worker.TaskReport;

/** SDD 4.5, RF3 and CA1: the space the publishing task may use comes from the contract, not from the worker's config. */
class ContractScopeTest {

    private static final String CONTRACT = """
            choreography: 1
            domain: architecture
            version: 1.0.0
            participants:
              - id: dev
                kind: agent
                tools: {tasks: [publish-adr]}
            scopes:
              publish-adr: {space: ARCHITECTURE}
            """;

    @TempDir
    Path dir;

    private static TaskContext task(JsonNode input) {
        return new TaskContext("/do/1/publish", "i-1", "c-1", 1, input, new WorkflowRef("examples", "adr", "1.0.0"),
                "chn-1", Lineage.NONE, null, Sensitivity.CONFIDENTIAL, new TaskReport());
    }

    private static JsonNode request(String space, URI doc) {
        return Json.obj().put("space", space).put("key", "adr-1").put("title", "ADR 1").put("documentRef", doc.toString());
    }

    /** CA1 */
    @Test
    void the_handler_reads_the_space_from_the_contract_and_refuses_another_before_any_call() throws Exception {
        Path contract = Files.writeString(dir.resolve("choreography.yaml"), CONTRACT);
        PublishingTest.MapBlobs blobs = new PublishingTest.MapBlobs();
        URI doc = blobs.put("# ADR".getBytes(StandardCharsets.UTF_8), "adr/1.md").toCompletableFuture().join();
        InMemoryPagePublisher pages = new InMemoryPagePublisher();
        PublishHandler handler = PublishHandler.fromContract(pages, blobs, contract, "publish-adr");

        JsonNode published = handler.execute(task(request("ARCHITECTURE", doc))).toCompletableFuture().join();
        assertThat(published.path("created").asBoolean()).isTrue();

        int reads = blobs.reads;
        assertThatThrownBy(() -> handler.execute(task(request("HR", doc))).toCompletableFuture().join())
                .isInstanceOf(CompletionException.class).satisfies(e -> {
                    ErrorInfo error = ((TaskFailure) e.getCause()).toErrorInfo();
                    assertThat(error.type()).isEqualTo(ErrorInfo.StandardType.AUTHORIZATION.uri());
                    assertThat(error.status()).isEqualTo(403);
                });
        assertThat(blobs.reads).isEqualTo(reads);
    }

    @Test
    void a_contract_without_the_scope_fails_closed() throws Exception {
        Path contract = Files.writeString(dir.resolve("choreography.yaml"), CONTRACT);
        PublishingTest.MapBlobs blobs = new PublishingTest.MapBlobs();

        assertThatThrownBy(() -> PublishHandler.fromContract(new InMemoryPagePublisher(), blobs, contract, "other-task"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("other-task");
    }

    @Test
    void a_contract_that_cannot_be_read_fails_closed() {
        assertThatThrownBy(() -> PublishHandler.fromContract(new InMemoryPagePublisher(),
                new PublishingTest.MapBlobs(), dir.resolve("missing.yaml"), "publish-adr"))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
