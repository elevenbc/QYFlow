package com.qyflow.engine.graph;

import java.util.*;

public record WorkflowSpec(String id, String name, String description, int schemaVersion,
                           List<NodeSpec> nodes, List<EdgeSpec> edges, Map<String, Object> metadata) {
    public WorkflowSpec {
        nodes = nodes == null ? List.of() : List.copyOf(nodes);
        edges = edges == null ? List.of() : List.copyOf(edges);
        metadata = ImmutableValues.map(metadata);
    }
}

