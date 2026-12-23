package com.qyflow.engine.graph;

import java.util.Map;

public record NodeSpec(String id, NodeType type, String name, Position position,
                       Map<String, Object> config, RetryPolicy retry, Integer timeoutMs) {
    public NodeSpec {
        config = ImmutableValues.map(config);
        retry = retry == null ? RetryPolicy.NONE : retry;
        position = position == null ? new Position(0, 0) : position;
    }
}

