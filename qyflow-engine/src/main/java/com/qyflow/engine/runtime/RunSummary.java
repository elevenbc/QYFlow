package com.qyflow.engine.runtime;

import com.qyflow.engine.scheduler.EdgeState;
import java.time.Instant;
import java.util.*;

public record RunSummary(String runId, String workflowId, int revision, String tenantId, String executionMode,
                         int maxConcurrency, RunStatus status, Long ttftMs, long durationMs,
                         long totalPromptTokens, long totalCompletionTokens,
                         List<NodeExecutionRecord> timeline, String outputText, String errorMessage,
                         Instant createdAt, Instant finishedAt, Map<String, EdgeState> edgeStates,
                         String parentRunId, String resumedFromCheckpointId, Set<String> replayedNodeIds) {
    public RunSummary(String runId, String workflowId, int revision, String tenantId, String executionMode,
                      int maxConcurrency, RunStatus status, Long ttftMs, long durationMs,
                      long totalPromptTokens, long totalCompletionTokens, List<NodeExecutionRecord> timeline,
                      String outputText, String errorMessage, Instant createdAt, Instant finishedAt, Map<String, EdgeState> edgeStates) {
        this(runId, workflowId, revision, tenantId, executionMode, maxConcurrency, status, ttftMs, durationMs,
                totalPromptTokens, totalCompletionTokens, timeline, outputText, errorMessage, createdAt, finishedAt,
                edgeStates, null, null, Set.of());
    }

    public RunSummary {
        timeline = List.copyOf(timeline);
        edgeStates = edgeStates == null ? Map.of() : Map.copyOf(edgeStates);
        replayedNodeIds = replayedNodeIds == null ? Set.of() : Set.copyOf(replayedNodeIds);
    }
}

