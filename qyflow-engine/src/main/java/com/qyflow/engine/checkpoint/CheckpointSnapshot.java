package com.qyflow.engine.checkpoint;

import com.qyflow.engine.runtime.NodeExecutionRecord;
import com.qyflow.engine.scheduler.EdgeState;
import java.util.Map;

public record CheckpointSnapshot(CheckpointSummary summary, String runId, String tenantId, int maxConcurrency,
                                 Map<String, Object> inputs, Map<String, NodeExecutionRecord> nodes,
                                 Map<String, EdgeState> edges, Map<String, Map<String, Object>> pendingResume,
                                 String parentRunId, String resumedFromCheckpointId) {}
