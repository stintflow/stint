package io.stintflow.worker.agent;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

/** Runs every command of one runtime inside its container (SDD 4.7, RF3). */
public final class IsolatedExecutor implements ProcessExecutor {

    private final ProcessExecutor inner;
    private final ContainerIsolation isolation;
    private final String runtime;
    private final Path inputDir;

    public IsolatedExecutor(ProcessExecutor inner, ContainerIsolation isolation, String runtime, Path inputDir) {
        this.inner = inner;
        this.isolation = isolation;
        this.runtime = runtime;
        this.inputDir = inputDir;
    }

    @Override
    public ProcessResult run(List<String> command, Path workdir, Duration timeout) {
        return inner.run(isolation.wrap(runtime, command, workdir, inputDir), workdir, timeout);
    }
}
