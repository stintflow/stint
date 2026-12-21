package io.stintflow.worker.workspace;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.PathMatcher;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * The fan-in of patches (SDD 4.11, RF3, RF4, RF7): applies them in the order given on a local integration branch, each
 * one checked against its write scope and the frozen tests, and runs the acceptance command after each application and
 * at the end. A patch that conflicts comes back with the new base; one that breaks the tests is taken out again.
 * Nothing is ever pushed (RF5): the copy cannot even reach its origin for writing.
 */
public final class Integration {

    /** @param maxRetries how many conflicts of one patch before it goes to a checkpoint; @param acceptance the command, empty for none */
    public record Config(int maxRetries, List<String> acceptance, List<String> frozen) {
        public Config {
            if (maxRetries < 1) {
                throw new IllegalArgumentException("maxRetries must be at least 1");
            }
            acceptance = List.copyOf(acceptance);
            frozen = List.copyOf(frozen);
        }
    }

    public sealed interface Outcome permits Applied, Conflict, Refused, TestsFailed {
    }

    public record Applied(String id, String commit) implements Outcome {
    }

    /** Come back with {@code newBase}, the head the patch must be redone on; {@code escalate} when it is the last try. */
    public record Conflict(String id, String newBase, int attempt, boolean escalate) implements Outcome {
    }

    public record Refused(String id, String reason) implements Outcome {
    }

    public record TestsFailed(String id, String output) implements Outcome {
    }

    public record Result(List<String> applied, boolean testsPassed, String head, Path dir, String branch) {
    }

    /** What is left of an integration once its branch has to wait for a checkpoint. */
    public record Handle(Path dir) {
        public void discard() {
            Git.deleteTree(dir);
        }
    }

    private final Path dir;
    private final Config config;
    private final String branch;
    private final String frozenHash;
    private final List<String> applied = new ArrayList<>();
    private final Map<String, Integer> conflicts = new HashMap<>();

    private Integration(Path dir, Config config, String branch) {
        this.dir = dir;
        this.config = config;
        this.branch = branch;
        this.frozenHash = hashOfFrozen();
    }

    public static Integration open(Path origin, String base, Path root, Config config) {
        try {
            Files.createDirectories(root);
            Path dir = Files.createTempDirectory(root, "int-");
            String branch = "integration/" + UUID.randomUUID().toString().substring(0, 8);
            try {
                Git.clone(origin, base, dir);
                Git.ok(dir, "checkout", "-q", "-b", branch);
            } catch (RuntimeException e) {
                Git.deleteTree(dir);
                throw e;
            }
            return new Integration(dir, config, branch);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public Path dir() {
        return dir;
    }

    public String branch() {
        return branch;
    }

    public Outcome apply(String id, byte[] patch, List<String> writeScope) {
        if (patch.length == 0) {
            return new Applied(id, head());
        }
        Path file = dir.resolveSibling(dir.getFileName() + "-" + id.replaceAll("[^A-Za-z0-9_.-]", "_") + ".patch");
        try {
            Files.write(file, patch);
            return apply(id, file, writeScope);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            try {
                Files.deleteIfExists(file);
            } catch (IOException ignored) {
                // a leftover patch file in the work root is harmless
            }
        }
    }

    private Outcome apply(String id, Path file, List<String> writeScope) {
        Git.Result numstat = Git.run(dir, "apply", "--numstat", file.toString());
        if (numstat.exit() != 0) {
            return new Refused(id, "the patch is not a valid diff: " + numstat.text());
        }
        List<PathMatcher> allowed = writeScope.stream()
                .map(glob -> FileSystems.getDefault().getPathMatcher("glob:" + glob)).toList();
        for (String line : numstat.text().split("\\R")) {
            String[] parts = line.split("\t", 3);
            if (parts.length < 3) {
                continue;
            }
            String path = parts[2];
            if (config.frozen().contains(path)) {
                return new Refused(id, "the patch touches " + path + ", a frozen test");
            }
            if (allowed.stream().noneMatch(m -> m.matches(Path.of(path)))) {
                return new Refused(id, "the patch touches " + path + ", outside the write scope " + writeScope);
            }
        }
        Git.Result check = Git.run(dir, "apply", "--index", file.toString());
        if (check.exit() != 0) {
            if (check.text().contains("does not apply") || check.text().contains("patch failed")) {
                int attempt = conflicts.merge(id, 1, Integer::sum);
                return new Conflict(id, head(), attempt, attempt >= config.maxRetries());
            }
            return new Refused(id, "the patch cannot be applied: " + check.text());
        }
        if (!hashOfFrozen().equals(frozenHash)) {
            Git.ok(dir, "reset", "-q", "--hard", "HEAD");
            return new Refused(id, "the patch changes a frozen test");
        }
        Git.ok(dir, "commit", "-q", "-m", "integrate " + id);
        Git.Result tests = acceptance();
        if (tests.exit() != 0) {
            Git.ok(dir, "reset", "-q", "--hard", "HEAD~1");
            return new TestsFailed(id, tests.text());
        }
        applied.add(id);
        return new Applied(id, head());
    }

    /** Runs the acceptance command one last time on the branch as it stands. */
    public Result finish() {
        boolean passed = acceptance().exit() == 0;
        return new Result(List.copyOf(applied), passed, head(), dir, branch);
    }

    /** Removes the integration copy; until then the branch waits for the delivery checkpoint (RF6). */
    public void discard() {
        Git.deleteTree(dir);
    }

    private String head() {
        return Git.ok(dir, "rev-parse", "HEAD");
    }

    private Git.Result acceptance() {
        if (config.acceptance().isEmpty()) {
            return new Git.Result(0, new byte[0]);
        }
        try {
            Process process = new ProcessBuilder(config.acceptance()).directory(dir.toFile())
                    .redirectErrorStream(true).start();
            byte[] out = process.getInputStream().readAllBytes();
            if (!process.waitFor(10, TimeUnit.MINUTES)) {
                process.destroyForcibly();
                return new Git.Result(124, "the acceptance command took too long".getBytes(StandardCharsets.UTF_8));
            }
            return new Git.Result(process.exitValue(), out);
        } catch (IOException e) {
            return new Git.Result(127, ("the acceptance command did not start: " + e.getMessage())
                    .getBytes(StandardCharsets.UTF_8));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new Git.Result(130, new byte[0]);
        }
    }

    private String hashOfFrozen() {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            for (String frozen : config.frozen().stream().sorted().toList()) {
                digest.update(frozen.getBytes(StandardCharsets.UTF_8));
                Path target = dir.resolve(frozen);
                if (Files.exists(target)) {
                    digest.update(Files.readAllBytes(target));
                }
            }
            return HexFormat.of().formatHex(digest.digest());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
