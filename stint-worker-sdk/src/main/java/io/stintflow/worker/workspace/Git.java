package io.stintflow.worker.workspace;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/** The few git calls the workspace needs. Only local ones: nothing here ever talks to a remote (SDD 4.11, RF5). */
final class Git {

    record Result(int exit, byte[] out) {
        String text() {
            return new String(out, StandardCharsets.UTF_8).strip();
        }
    }

    private Git() {
    }

    static Result run(Path dir, String... args) {
        List<String> command = new ArrayList<>(List.of("git", "-c", "user.name=stint", "-c", "user.email=stint@localhost",
                "-c", "core.autocrlf=false", "-c", "core.quotepath=false", "-c", "core.longpaths=true"));
        command.addAll(List.of(args));
        try {
            Process process = new ProcessBuilder(command).directory(dir.toFile()).redirectErrorStream(true).start();
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            process.getInputStream().transferTo(out);
            if (!process.waitFor(5, TimeUnit.MINUTES)) {
                process.destroyForcibly();
                throw new IllegalStateException("git " + String.join(" ", args) + " took too long");
            }
            return new Result(process.exitValue(), out.toByteArray());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    /** Runs and fails with git's own output when it exits with an error. */
    static String ok(Path dir, String... args) {
        Result result = run(dir, args);
        if (result.exit() != 0) {
            throw new IllegalStateException("git " + String.join(" ", args) + " failed: " + result.text());
        }
        return result.text();
    }

    /** A copy of {@code origin} at {@code base} in {@code target} (an empty directory), pushing disabled. */
    static void clone(Path origin, String base, Path target) {
        ok(target, "clone", "-q", "--shared", "--no-checkout", origin.toAbsolutePath().toString(), ".");
        ok(target, "remote", "set-url", "--push", "origin", "no-push://disabled");
        ok(target, "checkout", "-q", "--detach", base);
    }

    static void deleteTree(Path dir) {
        if (!Files.exists(dir)) {
            return;
        }
        try {
            Files.walkFileTree(dir, new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                    file.toFile().setWritable(true);
                    Files.delete(file);
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult postVisitDirectory(Path directory, IOException e) throws IOException {
                    Files.delete(directory);
                    return FileVisitResult.CONTINUE;
                }
            });
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
