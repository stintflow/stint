package io.stintflow.worker.agent;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * The isolation of SDD 4.7, RF3: the CLI runs in a container whose only writable mount is the workspace, whose input is
 * read-only and whose network is what the contract says. A runtime with no image is refused, never run bare. The paths are
 * mounted where they are, so the command needs no translation.
 */
public final class ContainerIsolation {

    private final String engine;
    private final Map<String, String> images;
    private final Network network;

    public ContainerIsolation(String engine, Map<String, String> imageByRuntime, Network network) {
        this.engine = engine;
        this.images = Map.copyOf(imageByRuntime);
        this.network = network;
    }

    public List<String> wrap(String runtime, List<String> command, Path workdir, Path inputDir) {
        String image = images.get(runtime);
        if (image == null) {
            throw new IllegalStateException("No image for the runtime " + runtime + ": it will not run outside a container");
        }
        List<String> wrapped = new ArrayList<>(List.of(engine, "run", "--rm"));
        if (network == Network.NONE) {
            wrapped.addAll(List.of("--network", "none"));
        }
        wrapped.addAll(List.of("-v", workdir + ":" + workdir, "-v", inputDir + ":" + inputDir + ":ro", "-w",
                workdir.toString(), image));
        wrapped.addAll(command);
        return wrapped;
    }
}
