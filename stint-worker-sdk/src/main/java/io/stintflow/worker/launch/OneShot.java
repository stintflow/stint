package io.stintflow.worker.launch;

import java.net.URI;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

import io.cloudevents.CloudEvent;
import io.stintflow.spi.BlobStore;
import io.stintflow.wire.CeWire;
import io.stintflow.worker.WorkerRuntime;

/**
 * The one-execution mode of the worker runtime (SDD 4.6, RF3): read the invoke by its pointer, run it, ship the result
 * and finish. An invoke that cannot be read, or a result that cannot be shipped, fails the run: nothing is shipped
 * half way and the engine's timeout and retry run the step again.
 */
public final class OneShot {

    private OneShot() {
    }

    public static CompletionStage<Void> run(WorkerRuntime runtime, BlobStore blobs, URI invoke,
            Function<CloudEvent, CompletionStage<Void>> ship) {
        return blobs.get(invoke).thenApply(CeWire::fromJson).thenCompose(runtime::handle).thenCompose(ship);
    }
}
