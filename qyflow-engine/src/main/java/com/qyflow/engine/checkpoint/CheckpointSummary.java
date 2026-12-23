package com.qyflow.engine.checkpoint;

import java.time.Instant;

public record CheckpointSummary(String checkpointId, String parentCheckpointId, int step, String workflowId,
                                int revision, String cursorNodeId, String status, int completedNodeCount, Instant createdAt) {}
