package com.qyflow.engine;

import com.qyflow.engine.graph.*;
import com.qyflow.engine.runtime.*;
import java.util.*;

public final class TestFixtures {
    private TestFixtures() {}
    public static EngineProperties properties() {
        return new EngineProperties(true, 8, 2, 2, 8, 16, 8, 16, 2, 8, 512, 4194304, 4000,
                "mock://local", "", "demo");
    }
    public static NodeSpec node(String id, NodeType type) { return node(id, type, Map.of()); }
    public static NodeSpec node(String id, NodeType type, Map<String, Object> config) {
        return new NodeSpec(id, type, id, new Position(0, 0), config, RetryPolicy.NONE, null);
    }
    public static EdgeSpec edge(String source, String target) { return edge(source, target, EdgeKind.NORMAL); }
    public static EdgeSpec edge(String source, String target, EdgeKind kind) {
        return new EdgeSpec(source + "-" + target + "-" + kind, source, target, kind, null);
    }
    public static WorkflowSpec spec(List<NodeSpec> nodes, EdgeSpec... edges) {
        return new WorkflowSpec("test", "Test", "", 1, nodes, List.of(edges), Map.of());
    }
    public static RunState state(Map<String, Object> inputs) {
        return new RunState(UUID.randomUUID().toString(), "test", 1, "test", inputs);
    }
}

