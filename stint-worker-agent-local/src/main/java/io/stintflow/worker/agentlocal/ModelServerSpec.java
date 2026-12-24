package io.stintflow.worker.agentlocal;

import java.net.URI;
import java.util.List;

/**
 * A model server the harness may start (SDD 4.9, RF7): the command, where it answers and the RAM it takes, declared in
 * configuration — the contract only names the model by a configuration reference.
 */
public record ModelServerSpec(String id, List<String> command, URI endpoint, long memoryMb) {
}
