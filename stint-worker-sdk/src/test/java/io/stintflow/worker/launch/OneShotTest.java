package io.stintflow.worker.launch;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;

import org.junit.jupiter.api.Test;

import io.cloudevents.CloudEvent;
import io.stintflow.spi.BlobNotFoundException;
import io.stintflow.spi.BlobStore;
import io.stintflow.spi.TaskInvocation;
import io.stintflow.spi.TaskResult;
import io.stintflow.spi.WorkflowRef;
import io.stintflow.spi.wire.CloudEventCodec;
import io.stintflow.wire.CeWire;
import io.stintflow.wire.DefaultCloudEventCodec;
import io.stintflow.wire.Json;
import io.stintflow.worker.TaskHandlerRegistry;
import io.stintflow.worker.WorkerRuntime;

/** SDD 4.6, RF3: the one-execution mode reads the invoke by pointer, runs it, ships the result and ends. */
class OneShotTest {

    private static final CloudEventCodec CODEC = new DefaultCloudEventCodec();

    static final class Blobs implements BlobStore {
        final Map<URI, byte[]> data = new ConcurrentHashMap<>();

        @Override
        public CompletionStage<URI> put(byte[] bytes, String key) {
            URI uri = URI.create("mem://" + key);
            data.put(uri, bytes);
            return CompletableFuture.completedFuture(uri);
        }

        @Override
        public CompletionStage<byte[]> get(URI ref) {
            byte[] bytes = data.get(ref);
            return bytes == null ? CompletableFuture.failedFuture(new BlobNotFoundException(ref, "absent"))
                    : CompletableFuture.completedFuture(bytes);
        }

        @Override
        public CompletionStage<Void> delete(URI ref) {
            data.remove(ref);
            return CompletableFuture.completedFuture(null);
        }
    }

    private static CloudEvent invoke() {
        return CODEC.toEvent(new TaskInvocation("i-1", "/do/1/work", "corr-1", new WorkflowRef("ns", "wf", "1.0.0"),
                "work", Json.obj().put("n", 2), 1));
    }

    @Test
    void the_invoke_is_read_by_pointer_run_and_its_result_shipped() {
        Blobs blobs = new Blobs();
        URI pointer = blobs.put(CeWire.toJson(invoke()), "invokes/corr-1").toCompletableFuture().join();
        WorkerRuntime runtime = new WorkerRuntime(new TaskHandlerRegistry().register("work",
                ctx -> CompletableFuture.completedFuture(Json.obj().put("doubled", ctx.input().get("n").asInt() * 2))),
                blobs);
        List<CloudEvent> shipped = new ArrayList<>();

        OneShot.run(runtime, blobs, pointer, event -> {
            shipped.add(event);
            return CompletableFuture.completedFuture(null);
        }).toCompletableFuture().join();

        assertThat(shipped).hasSize(1);
        TaskResult result = CODEC.toResult(shipped.get(0));
        assertThat(result.status()).isEqualTo(TaskResult.Status.COMPLETED);
        assertThat(result.output().get("doubled").asInt()).isEqualTo(4);
        assertThat(result.correlationId()).isEqualTo("corr-1");
    }

    @Test
    void an_invoke_that_cannot_be_read_ships_nothing_and_fails_so_the_engine_retries() {
        Blobs blobs = new Blobs();
        List<CloudEvent> shipped = new ArrayList<>();

        CompletionStage<Void> run = OneShot.run(new WorkerRuntime(new TaskHandlerRegistry(), blobs), blobs,
                URI.create("mem://invokes/missing"), event -> {
                    shipped.add(event);
                    return CompletableFuture.completedFuture(null);
                });

        org.assertj.core.api.Assertions.assertThatThrownBy(() -> run.toCompletableFuture().join())
                .isInstanceOf(CompletionException.class);
        assertThat(shipped).isEmpty();
    }

    @Test
    void a_result_that_cannot_be_shipped_fails_the_execution() {
        Blobs blobs = new Blobs();
        URI pointer = blobs.put(CeWire.toJson(invoke()), "invokes/corr-1").toCompletableFuture().join();
        WorkerRuntime runtime = new WorkerRuntime(new TaskHandlerRegistry().register("work",
                ctx -> CompletableFuture.completedFuture(Json.obj())), blobs);

        CompletionStage<Void> run = OneShot.run(runtime, blobs, pointer,
                event -> CompletableFuture.failedFuture(new IllegalStateException("queue down")));

        org.assertj.core.api.Assertions.assertThatThrownBy(() -> run.toCompletableFuture().join())
                .hasMessageContaining("queue down");
    }
}
