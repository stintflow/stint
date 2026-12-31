package io.stintflow.worker.workspace;

import java.net.URI;
import java.util.List;

/** The change a task made, as a diff against the base commit, in the blob store (SDD 4.11, RF2). */
public record Patch(URI ref, boolean empty, List<String> files) {
}
