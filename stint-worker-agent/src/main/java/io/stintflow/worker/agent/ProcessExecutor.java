package io.stintflow.worker.agent;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

/** How an adapter runs its CLI: locally, or inside a container ({@link IsolatedExecutor}); a fake in tests. */
public interface ProcessExecutor {

    ProcessResult run(List<String> command, Path workdir, Duration timeout);
}
