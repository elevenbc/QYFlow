package com.qyflow.engine.api;

import com.qyflow.engine.graph.WorkflowSpec;
import java.util.Map;

public record RunRequest(String workflowId, Integer revision, String tenantId, Map<String, Object> inputs,
                         Integer maxConcurrency, Boolean usePublished, WorkflowSpec inlineSpec) {
    public int concurrency() { return maxConcurrency == null ? 4 : maxConcurrency; }
    public boolean published() { return usePublished == null || usePublished; }
}

