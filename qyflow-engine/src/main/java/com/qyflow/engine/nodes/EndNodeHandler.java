package com.qyflow.engine.nodes;

import com.qyflow.engine.graph.*;
import com.qyflow.engine.runtime.*;
import org.springframework.stereotype.Component;
import java.util.*;

@Component
public class EndNodeHandler implements NodeHandler {
    public NodeType supportedType() { return NodeType.END; }
    public NodeResult execute(NodeSpec node, NodeContext ctx) {
        Object value = ctx.templates().resolve(node.config().getOrDefault("template", node.config().getOrDefault("output", "")));
        String text = Objects.toString(value, "");
        return NodeResult.success(Map.of("output", value == null ? "" : value, "content", text), text);
    }
}

