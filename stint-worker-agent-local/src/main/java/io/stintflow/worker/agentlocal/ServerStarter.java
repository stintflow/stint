package io.stintflow.worker.agentlocal;

/** Starts a model server; {@link ProcessServerStarter} for real ones, a fake in tests. */
@FunctionalInterface
public interface ServerStarter {

    Running start(ModelServerSpec spec);

    interface Running {

        /** Whether the server already answers. */
        boolean ready();

        void stop();
    }
}
