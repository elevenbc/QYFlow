package com.qyflow.engine.runtime;

import com.qyflow.engine.scheduler.EdgeState;
import java.time.Instant;
import java.util.*;

public record RunSummary(String runId, String workflowId, int revision, String tenantId, String executionMode,
                         int maxConcurrency, RunStatus status, Long ttftMs, long durationMs,
                         long totalPromptTokens, long totalCompletionTokens,
                         List<NodeExecutionRecord> timeline, String outputText, String errorMessage,
                         Instant createdAt, Instant finishedAt, Map<String, EdgeState> edgeStates) {
    public RunSummary {
        timeline = List.copyOf(timeline);
        edgeStates = edgeStates == null ? Map.of() : Map.copyOf(edgeStates);
    }
}

