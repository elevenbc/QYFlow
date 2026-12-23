package com.qyflow.engine.revision;

import java.util.List;

public record RevisionInvalidated(String workflowId, List<Integer> revisions) {
    public RevisionInvalidated(String workflowId, int revision) {
        this(workflowId, revision > 0 ? List.of(revision) : List.of());
    }
}
