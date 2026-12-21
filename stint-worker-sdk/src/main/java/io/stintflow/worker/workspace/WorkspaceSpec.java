package io.stintflow.worker.workspace;

import java.util.List;

/** SDD 4.11, RF7: the scope of a write is what the contract's {@code write(glob)} tools allow, no more. */
public final class WorkspaceSpec {

    private WorkspaceSpec() {
    }

    public static List<String> writeScope(List<String> inlineTools) {
        return inlineTools.stream().filter(t -> t.startsWith("write(") && t.endsWith(")"))
                .map(t -> t.substring("write(".length(), t.length() - 1)).toList();
    }
}
