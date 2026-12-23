package com.qyflow.engine.runtime;

import java.time.Instant;
import java.util.*;

public record NodeExecutionRecord(String nodeId, String nodeName, NodeStatus status, Instant startedAt,
                                  Instant finishedAt, long durationMs, Long ttftMs, int attempts,
                                  TokenUsage tokenUsage, Map<String, Object> outputs, String textOutput,
                                  Boolean branchResult, List<Map<String, Object>> trace, String errorMessage, String errorCode) {
    public static NodeExecutionRecord of(String id, String name, Instant start, Instant end,
                                         long duration, Long ttft, int attempts, NodeResult result) {
        return new NodeExecutionRecord(id, name, result.status(), start, end, duration, ttft, attempts,
                result.usage(), result.outputs(), result.textOutput(), result.branchResult(), result.trace(),
                result.errorMessage(), result.errorCode());
    }
}

