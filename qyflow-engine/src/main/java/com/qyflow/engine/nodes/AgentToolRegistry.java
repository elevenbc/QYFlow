package com.qyflow.engine.nodes;

import com.qyflow.engine.runtime.Cancellation;
import org.springframework.stereotype.Component;
import java.math.BigDecimal;
import java.util.*;

@Component
public class AgentToolRegistry {
    @FunctionalInterface public interface Tool {
        Object call(Map<String, Object> args, Cancellation cancellation) throws Exception;
    }
    private final Map<String, Tool> tools = Map.of(
            "search", (args, cancellation) -> "Evidence retrieved for " + Objects.toString(args.get("query"), "topic")
                    + ": verify data quality, demand and operational risk.",
            "risk_check", (args, cancellation) -> Map.of("risk", "moderate", "verificationRequired", true),
            "calculator", (args, cancellation) -> new BigDecimal(Objects.toString(args.getOrDefault("a", 0)))
                    .add(new BigDecimal(Objects.toString(args.getOrDefault("b", 0)))),
            "echo", (args, cancellation) -> Objects.toString(args.get("text"), ""));
    public Set<String> names() { return tools.keySet(); }
    public Object invoke(String name, Map<String, Object> args, Cancellation cancellation) throws Exception {
        Tool tool = tools.get(name);
        if (tool == null) throw new IllegalArgumentException("Unknown agent tool: " + name);
        cancellation.check();
        return tool.call(args, cancellation);
    }
}

