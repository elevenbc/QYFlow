package com.qyflow.engine.graph;

import java.util.*;

public record CompiledPlan(WorkflowSpec spec, String startId, Map<String, NodeSpec> nodes,
                           Map<String, List<EdgeSpec>> outgoing, Map<String, List<EdgeSpec>> incoming,
                           List<String> topologyOrder, Map<String, Fan> fan) {
    public record Fan(int fanIn, int fanOut) {}

    public CompiledPlan {
        nodes = Collections.unmodifiableMap(new LinkedHashMap<>(nodes));
        outgoing = copyEdges(outgoing);
        incoming = copyEdges(incoming);
        topologyOrder = List.copyOf(topologyOrder);
        fan = Collections.unmodifiableMap(new LinkedHashMap<>(fan));
    }

    private static Map<String, List<EdgeSpec>> copyEdges(Map<String, List<EdgeSpec>> source) {
        Map<String, List<EdgeSpec>> copy = new LinkedHashMap<>();
        source.forEach((key, value) -> copy.put(key, List.copyOf(value)));
        return Collections.unmodifiableMap(copy);
    }
}

