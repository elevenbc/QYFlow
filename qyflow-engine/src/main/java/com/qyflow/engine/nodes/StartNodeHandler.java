package com.qyflow.engine.nodes;

import com.qyflow.engine.graph.*;
import com.qyflow.engine.runtime.*;
import org.springframework.stereotype.Component;
import java.util.*;

@Component
public class StartNodeHandler implements NodeHandler {
    public NodeType supportedType() { return NodeType.START; }
    public NodeResult execute(NodeSpec node, NodeContext ctx) {
        Map<String, Object> normalized = new LinkedHashMap<>(NodeConfig.map(node.config().get("defaults")));
        normalized.putAll(ctx.inputs());
        if (node.config().get("required") instanceof List<?> required) {
            for (Object field : required) {
                Object value = normalized.get(field.toString());
                if (value == null || value instanceof String text && text.isBlank()) {
                    return NodeResult.failed("Missing required input: " + field);
                }
            }
        }
        return NodeResult.success(normalized, "");
    }
}

