package com.qyflow.engine.nodes;

import com.qyflow.engine.graph.*;
import com.qyflow.engine.runtime.*;
import org.springframework.stereotype.Component;
import java.math.BigDecimal;
import java.util.*;

@Component
public class ConditionNodeHandler implements NodeHandler {
    public NodeType supportedType() { return NodeType.CONDITION; }
    public NodeResult execute(NodeSpec node, NodeContext ctx) {
        Map<String, Object> config = node.config().get("expression") instanceof Map<?, ?>
                ? NodeConfig.map(node.config().get("expression")) : node.config();
        Object left = ctx.templates().resolve(config.get("left"));
        Object right = ctx.templates().resolve(config.get("right"));
        String operator = NodeConfig.text(config, "operator", "equals");
        boolean branch = switch (operator) {
            case "contains" -> left instanceof Collection<?> list ? list.contains(right)
                    : left instanceof Map<?, ?> map ? map.containsKey(right) : left != null && right != null && left.toString().contains(right.toString());
            case "equals" -> equal(left, right);
            case "notEquals" -> !equal(left, right);
            case "gt" -> number(left).compareTo(number(right)) > 0;
            case "lt" -> number(left).compareTo(number(right)) < 0;
            case "isEmpty" -> empty(left);
            case "notEmpty" -> !empty(left);
            default -> throw new IllegalArgumentException("Unsupported condition: " + operator);
        };
        return new NodeResult(NodeStatus.SUCCEEDED, Map.of("branchResult", branch, "output", branch),
                Boolean.toString(branch), TokenUsage.ZERO, branch, List.of(), null);
    }
    private static boolean equal(Object a, Object b) {
        return a instanceof Number && b instanceof Number ? number(a).compareTo(number(b)) == 0 : Objects.equals(a, b);
    }
    private static BigDecimal number(Object value) { return new BigDecimal(Objects.toString(value, "")); }
    private static boolean empty(Object value) {
        return value == null || value instanceof String text && text.isBlank()
                || value instanceof Collection<?> collection && collection.isEmpty()
                || value instanceof Map<?, ?> map && map.isEmpty();
    }
}

