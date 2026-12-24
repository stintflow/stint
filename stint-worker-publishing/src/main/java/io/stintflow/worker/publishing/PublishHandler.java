package io.stintflow.worker.publishing;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.stintflow.spi.BlobNotFoundException;
import io.stintflow.spi.BlobStore;
import io.stintflow.wire.ClaimCheck;
import io.stintflow.wire.Json;
import io.stintflow.worker.TaskContext;
import io.stintflow.worker.TaskFailure;
import io.stintflow.worker.TaskHandler;

/**
 * The task behind {@code publish-page} (SDD 3a.6, 4.5). Its input is {@code { space, key, title, documentRef, labels? }};
 * the document — markdown, already redacted — by pointer. A space other than the one allowed is refused <b>before</b>
 * the document is read or any call is made ({@code authorization} 403). The page carries the instance's level as a
 * label. Its output: {@code { id, url, version, created }}. Logs carry ids only.
 */
public final class PublishHandler implements TaskHandler {

    private static final Logger LOG = LoggerFactory.getLogger(PublishHandler.class);

    private final PagePublisher publisher;
    private final BlobStore blobs;
    private final String allowedSpace;
    private final io.stintflow.spi.AuditLog audit;
    private final java.time.InstantSource clock;

    /** @param allowedSpace the one space this worker may publish to ({@code stint.publishing.space}) */
    public PublishHandler(PagePublisher publisher, BlobStore blobs, String allowedSpace) {
        this(publisher, blobs, allowedSpace, null, java.time.InstantSource.system());
    }

    /** As above, and each page published is recorded in {@code audit} (SDD 3c.5, 4.4): the space, the id, whether it was created; no text. */
    public PublishHandler(PagePublisher publisher, BlobStore blobs, String allowedSpace, io.stintflow.spi.AuditLog audit,
            java.time.InstantSource clock) {
        this.audit = audit == null ? io.stintflow.spi.AuditLog.NONE : audit;
        this.clock = clock;
        this.publisher = Objects.requireNonNull(publisher, "publisher");
        this.blobs = Objects.requireNonNull(blobs, "blobs");
        if (allowedSpace == null || allowedSpace.isBlank()) {
            throw new IllegalArgumentException("One allowed space is required");
        }
        this.allowedSpace = allowedSpace;
    }

    /**
     * SDD 4.5, RF3: the allowed space is the contract's {@code scopes.<task>.space}, not the worker's configuration.
     * A contract that cannot be read, or has no such scope, refuses to build the handler (fail closed).
     */
    public static PublishHandler fromContract(PagePublisher publisher, BlobStore blobs, java.nio.file.Path contract,
            String task) {
        JsonNode space;
        try {
            space = new com.fasterxml.jackson.dataformat.yaml.YAMLMapper().readTree(java.nio.file.Files.readAllBytes(contract))
                    .path("scopes").path(task).path("space");
        } catch (java.io.IOException e) {
            throw new IllegalArgumentException("The contract " + contract + " cannot be read: " + e.getMessage(), e);
        }
        if (!space.isTextual() || space.asText().isBlank()) {
            throw new IllegalArgumentException("The contract " + contract + " has no scopes." + task + ".space");
        }
        return new PublishHandler(publisher, blobs, space.asText());
    }

    @Override
    public CompletionStage<JsonNode> execute(TaskContext ctx) {
        JsonNode input = ctx.input();
        String space = input.path("space").asText("");
        if (!allowedSpace.equals(space)) {
            LOG.warn("Task {} of instance {}: publishing to space '{}' refused, only '{}' is allowed", ctx.taskId(),
                    ctx.instanceId(), space, allowedSpace);
            return CompletableFuture.failedFuture(PublishFailures.spaceNotAllowed(space, allowedSpace));
        }
        String key = input.path("key").asText("");
        String title = input.path("title").asText("");
        URI documentRef;
        try {
            if (key.isBlank() || title.isBlank()) {
                throw PublishFailures.validation("key and title are required");
            }
            documentRef = pointer(input.get("documentRef"));
        } catch (TaskFailure failure) {
            return CompletableFuture.failedFuture(failure);
        }
        List<String> labels = new ArrayList<>();
        input.path("labels").forEach(l -> labels.add(l.asText()));
        return blobs.get(documentRef).handle((bytes, failure) -> {
            if (failure != null) {
                throw new CompletionException(BlobNotFoundException.in(failure)
                        ? PublishFailures.validation("The document is not in the blob store")
                        : PublishFailures.unavailable(503, "The document could not be read from the blob store",
                                null));
            }
            return bytes;
        }).thenApply(bytes -> {
            PagePublisher.PublishedPage page = publisher.publish(new PagePublisher.Page(space, key, title,
                    StorageFormat.fromMarkdown(new String(bytes, StandardCharsets.UTF_8)), labels, ctx.sensitivity()));
            LOG.info("Task {} of instance {}: page {} in space {} ({})", ctx.taskId(), ctx.instanceId(), page.id(),
                    space, page.created() ? "created" : "already published");
            audit.append(new io.stintflow.spi.AuditLog.AuditRecord(ctx.instanceId(), ctx.chainId(), clock.instant(), "publish",
                    ctx.taskId(), ctx.sensitivity(), "publish-page", page.created() ? "created" : "unchanged",
                    java.util.Map.of("space", space, "page", page.id()))).toCompletableFuture().join();
            ObjectNode out = Json.obj();
            out.put("id", page.id());
            out.put("url", page.url().toString());
            out.put("version", page.version());
            out.put("created", page.created());
            return out;
        });
    }

    private static URI pointer(JsonNode node) {
        String text = node == null ? null : ClaimCheck.isPointer(node) ? node.get(ClaimCheck.POINTER_FIELD).asText()
                : node.isTextual() ? node.asText() : null;
        try {
            URI uri = text == null ? null : URI.create(text);
            if (uri == null || uri.getScheme() == null) {
                throw PublishFailures.validation("documentRef must be a pointer to the document (a URI)");
            }
            return uri;
        } catch (IllegalArgumentException e) {
            throw PublishFailures.validation("documentRef must be a pointer to the document (a URI)");
        }
    }
}
