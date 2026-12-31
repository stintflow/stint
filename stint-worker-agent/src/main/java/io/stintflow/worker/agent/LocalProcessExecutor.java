package io.stintflow.worker.agent;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/** A subprocess with a time limit (SDD 4.7, 8c): past it, the process and its children are killed. */
public final class LocalProcessExecutor implements ProcessExecutor {

    @Override
    public ProcessResult run(List<String> command, Path workdir, Duration timeout) {
        try {
            Process process = new ProcessBuilder(command).directory(workdir.toFile()).redirectErrorStream(true).start();
            CompletableFuture<String> out = CompletableFuture.supplyAsync(() -> {
                try {
                    return new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
                } catch (IOException e) {
                    return "";
                }
            });
            if (!process.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                process.descendants().forEach(ProcessHandle::destroyForcibly);
                process.destroyForcibly();
                process.waitFor(5, TimeUnit.SECONDS);
                return new ProcessResult(-1, "", true);
            }
            return new ProcessResult(process.exitValue(), out.join(), false);
        } catch (IOException e) {
            throw new AgentRuntimeException(AgentRuntimeException.Reason.EXIT, "the process could not start");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AgentRuntimeException(AgentRuntimeException.Reason.TIMEOUT, "interrupted");
        }
    }
}
