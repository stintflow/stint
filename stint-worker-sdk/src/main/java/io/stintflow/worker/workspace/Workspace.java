package io.stintflow.worker.workspace;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import io.stintflow.spi.BlobStore;

/**
 * A copy of the repository for one invocation (SDD 4.11, RF1): a local clone at the base commit, so nothing — not even
 * a worktree entry — is written to the origin. Its changes leave as a {@link Patch}; the copy is removed on
 * {@link #close()} (RF6).
 */
public final class Workspace implements AutoCloseable {

    private final Path dir;
    private final String base;
    private final List<String> writeScope;

    private Workspace(Path dir, String base, List<String> writeScope) {
        this.dir = dir;
        this.base = base;
        this.writeScope = List.copyOf(writeScope);
    }

    public static Workspace create(Path origin, String base, List<String> writeScope, Path root) {
        try {
            Files.createDirectories(root);
            Path dir = Files.createTempDirectory(root, "ws-");
            try {
                Git.clone(origin, base, dir);
            } catch (RuntimeException e) {
                Git.deleteTree(dir);
                throw e;
            }
            return new Workspace(dir, base, writeScope);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public Path dir() {
        return dir;
    }

    /** What the participant may write here (its {@code write(glob)} tools); the integrator checks it again. */
    public List<String> writeScope() {
        return writeScope;
    }

    /** The diff of everything changed since the base, stored under {@code key}; empty when nothing changed. */
    public Patch patch(BlobStore blobs, String key) {
        Git.ok(dir, "add", "-A");
        byte[] diff = Git.run(dir, "diff", "--cached", "--binary", "HEAD").out();
        String names = Git.ok(dir, "diff", "--cached", "--name-only", "HEAD");
        List<String> files = names.isBlank() ? List.of() : List.of(names.split("\\R"));
        return new Patch(blobs.put(diff, key).toCompletableFuture().join(), diff.length == 0, files);
    }

    public String base() {
        return base;
    }

    @Override
    public void close() {
        Git.deleteTree(dir);
    }
}
