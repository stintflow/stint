package io.stintflow.worker.agentlocal;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The lazy model servers of the harness (SDD 4.9, RF7). A server starts only when a participant asks for its model
 * ({@link #acquire}) and stays up, idle, until the RAM is needed: to start a model that would not fit, idle servers are
 * stopped, oldest first; if the rest are in use the request is refused ({@link ModelServerBusy}) — a big model never
 * displaces one that is working. The memory in use is recorded per stage at each acquisition, so the peak of a stage is
 * known (CA7).
 */
public final class ModelServers implements AutoCloseable {

    /** A hold on a running model; closing it makes the model eligible for eviction. */
    public interface Lease extends AutoCloseable {
        URI endpoint();

        @Override
        void close();
    }

    private static final class Entry {
        final ModelServerSpec spec;
        final ServerStarter.Running server;
        int leases;

        Entry(ModelServerSpec spec, ServerStarter.Running server) {
            this.spec = spec;
            this.server = server;
        }
    }

    private final Map<String, ModelServerSpec> specs = new HashMap<>();
    private final Map<String, Entry> running = new LinkedHashMap<>();
    private final Map<String, Long> peaks = new HashMap<>();
    private final long ramMb;
    private final ServerStarter starter;
    private final Duration startupTimeout;

    public ModelServers(List<ModelServerSpec> specs, long ramMb, ServerStarter starter, Duration startupTimeout) {
        specs.forEach(s -> this.specs.put(s.id(), s));
        this.ramMb = ramMb;
        this.starter = starter;
        this.startupTimeout = startupTimeout;
    }

    public synchronized Lease acquire(String id, String stage) {
        ModelServerSpec spec = specs.get(id);
        if (spec == null) {
            throw new IllegalArgumentException("No model server " + id + " is configured");
        }
        Entry entry = running.get(id);
        if (entry == null) {
            makeRoom(spec);
            entry = start(spec);
            running.put(id, entry);
        }
        entry.leases++;
        peaks.merge(stage, used(), Math::max);
        Entry held = entry;
        return new Lease() {
            private boolean open = true;

            @Override
            public URI endpoint() {
                return held.spec.endpoint();
            }

            @Override
            public void close() {
                synchronized (ModelServers.this) {
                    if (open) {
                        open = false;
                        held.leases--;
                    }
                }
            }
        };
    }

    /** The ids of the servers up now, oldest first. */
    public synchronized List<String> running() {
        return new ArrayList<>(running.keySet());
    }

    /** The most memory, in MB, the servers held at an acquisition of each stage. */
    public synchronized Map<String, Long> peaks() {
        return Map.copyOf(peaks);
    }

    @Override
    public synchronized void close() {
        new ArrayList<>(running.values()).forEach(e -> {
            e.server.stop();
            running.remove(e.spec.id());
        });
    }

    private long used() {
        return running.values().stream().mapToLong(e -> e.spec.memoryMb()).sum();
    }

    private void makeRoom(ModelServerSpec spec) {
        while (used() + spec.memoryMb() > ramMb) {
            Entry victim = running.values().stream().filter(e -> e.leases == 0).findFirst().orElse(null);
            if (victim == null) {
                throw new ModelServerBusy("There is no room for " + spec.id() + " (" + spec.memoryMb() + " MB of " + ramMb
                        + "): the models up are in use");
            }
            victim.server.stop();
            running.remove(victim.spec.id());
        }
    }

    private Entry start(ModelServerSpec spec) {
        ServerStarter.Running server = starter.start(spec);
        long until = System.nanoTime() + startupTimeout.toNanos();
        try {
            while (!server.ready()) {
                if (System.nanoTime() > until) {
                    throw new ModelServerFailed(spec.id() + " did not become ready in " + startupTimeout);
                }
                Thread.sleep(20);
            }
        } catch (ModelServerFailed e) {
            server.stop();
            throw e;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            server.stop();
            throw new ModelServerFailed(spec.id() + " was interrupted while starting");
        }
        return new Entry(spec, server);
    }
}
