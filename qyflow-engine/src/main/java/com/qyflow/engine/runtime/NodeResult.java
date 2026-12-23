package com.qyflow.engine.runtime;

import com.qyflow.engine.graph.ImmutableValues;
import java.util.*;

public record NodeResult(NodeStatus status, Map<String, Object> outputs, String textOutput,
                         TokenUsage usage, Boolean branchResult, List<Map<String, Object>> trace,
                         String errorMessage, String errorCode) {
    public NodeResult(NodeStatus status, Map<String, Object> outputs, String textOutput, TokenUsage usage,
                      Boolean branchResult, List<Map<String, Object>> trace, String errorMessage) {
        this(status, outputs, textOutput, usage, branchResult, trace, errorMessage, null);
    }
    public NodeResult {
        Objects.requireNonNull(status);
        outputs = ImmutableValues.map(outputs);
        usage = usage == null ? TokenUsage.ZERO : usage;
        trace = trace == null ? List.of() : trace.stream().map(ImmutableValues::map).toList();
    }

    public static NodeResult success(Map<String, Object> outputs, String text) {
        return new NodeResult(NodeStatus.SUCCEEDED, outputs, text, TokenUsage.ZERO, null, List.of(), null);
    }

    public static NodeResult failed(String error) {
        return new NodeResult(NodeStatus.FAILED, Map.of(), null, TokenUsage.ZERO, null, List.of(), error);
    }

    public static NodeResult skipped() {
        return new NodeResult(NodeStatus.SKIPPED, Map.of(), null, TokenUsage.ZERO, null, List.of(), null);
    }
}

