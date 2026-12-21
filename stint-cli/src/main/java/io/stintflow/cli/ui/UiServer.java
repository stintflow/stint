package io.stintflow.cli.ui;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.List;

/** The read-only page of the choreography (SDD 4.4, RF1 and RF2). */
public final class UiServer implements AutoCloseable {

    private UiServer() {
    }

    public static UiServer start(List<Path> paths, List<String> external, Path contract, int port) throws IOException {
        throw new UnsupportedOperationException("SDD 4.4: not implemented");
    }

    public int port() {
        throw new UnsupportedOperationException("SDD 4.4: not implemented");
    }

    public InetSocketAddress address() {
        throw new UnsupportedOperationException("SDD 4.4: not implemented");
    }

    @Override
    public void close() {
    }
}
