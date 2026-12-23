package com.qyflow.engine.nodes;

import com.qyflow.engine.admission.AdmissionRejectedException;
import com.qyflow.engine.graph.*;
import com.qyflow.engine.runtime.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import java.util.*;
import java.util.concurrent.*;

@Component
public class AgentGraphNodeHandler implements NodeHandler {
    public static final String APPROVAL_REQUIRED = "APPROVAL_REQUIRED";
    private final AgentToolRegistry registry;
    private final LlmNodeHandler model;

    public AgentGraphNodeHandler(AgentToolRegistry registry) { this(registry, null); }

    @Autowired
    public AgentGraphNodeHandler(AgentToolRegistry registry, LlmNodeHandler model) {
        this.registry = registry;
        this.model = model;
    }
    public NodeType supportedType() { return NodeType.AGENT_GRAPH; }

    @Override public NodeResult execute(NodeSpec node, NodeContext ctx) {
        Map<String, Object> config = node.config();
        int maxSteps = NodeConfig.integer(config, "maxSteps", 5);
        int maxCalls = NodeConfig.integer(config, "maxToolCalls", 3);
        int timeout = NodeConfig.integer(config, "timeoutMs", 15000);
        if (maxSteps < 1 || maxCalls < 0 || timeout < 1) return NodeResult.failed("Invalid agent budgets");
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeout);
        String task = ctx.templates().text(config.getOrDefault("task", "{{inputs.topic}}"));
        List<?> requested = config.get("tools") instanceof List<?> list ? list : List.of("search", "risk_check");
        List<String> tools = requested.stream().map(Object::toString).distinct().toList();
        Set<String> whitelist = new HashSet<>(tools);
        if (!registry.names().containsAll(whitelist)) return NodeResult.failed("Unknown tool in agent whitelist");
        Map<String, Object> resume = ctx.pendingResumeState(node.id())
                .orElseGet(() -> NodeConfig.map(ctx.templates().resolve(config.get("resumeState"))));
        List<Map<String, Object>> trace = new ArrayList<>();
        if (resume.get("trace") instanceof List<?> previous) previous.forEach(step -> trace.add(NodeConfig.map(step)));
        int step = NodeConfig.integer(resume, "nextStep", 1);
        int calls = NodeConfig.integer(resume, "toolCalls", 0);
        int nextTool = NodeConfig.integer(resume, "nextTool", 0);
        if (step < 1 || step != trace.size() + 1 || calls < 0 || nextTool < 0 || nextTool > tools.size()
                || calls != nextTool || calls > maxCalls) return NodeResult.failed("Invalid resumeState");
        try {
            ctx.checkpoint(snapshot(trace, step, calls, nextTool));
            while (step <= maxSteps) {
                ctx.checkCancelled();
                if (System.nanoTime() >= deadline) throw new TimeoutException("Agent time budget exhausted");
                if (nextTool >= tools.size() || calls >= maxCalls || step == maxSteps) {
                    String answer = "Agent analysis: " + task + ". Evidence: " + trace.stream()
                            .map(item -> Objects.toString(item.get("observation"), "")).toList();
                    TokenUsage usage = TokenUsage.ZERO;
                    if (config.containsKey("model")) {
                        var completion = model.generate(node, ctx, answer);
                        answer = completion.content();
                        usage = completion.usage();
                    } else {
                        ctx.emitToken(node.id(), answer);
                    }
                    trace.add(Map.of("step", step, "thoughtSummary", "Synthesize observed evidence",
                            "tool", "", "args", Map.of(), "observation", answer));
                    return new NodeResult(NodeStatus.SUCCEEDED, Map.of("output", answer, "content", answer,
                            "toolCalls", calls, "steps", step, "budgetLimited", nextTool < tools.size()),
                            answer, usage, null, trace, null);
                }
                String tool = tools.get(nextTool);
                Map<String, Object> args = new LinkedHashMap<>(Map.of("query", task, "text", task));
                args.putAll(NodeConfig.map(ctx.templates().resolve(NodeConfig.map(config.get("toolArgs")).get(tool))));
                boolean approved = Boolean.TRUE.equals(ctx.inputs().get("approved"));
                if ((Boolean.parseBoolean(Objects.toString(ctx.templates().resolve(config.get("requireApproval")), "false"))
                        || Boolean.TRUE.equals(ctx.inputs().get("requireApproval"))) && !approved) {
                    return new NodeResult(NodeStatus.FAILED, Map.of("resumeState", snapshot(trace, step, calls, nextTool)),
                            null, TokenUsage.ZERO, null, trace, "Approval required for " + tool, APPROVAL_REQUIRED);
                }
                Object observation = registry.invoke(tool, args, ctx.cancellation());
                trace.add(Map.of("step", step, "thoughtSummary", "Gather evidence using " + tool,
                        "tool", tool, "args", args, "observation", observation));
                calls++;
                step++;
                nextTool++;
                ctx.checkpoint(snapshot(trace, step, calls, nextTool));
            }
            return interrupted(trace, step, calls, nextTool, "Agent step budget exhausted");
        } catch (AdmissionRejectedException | CancellationException ex) {
            throw ex;
        } catch (Exception ex) {
            return interrupted(trace, step, calls, nextTool, Objects.toString(ex.getMessage(), ex.getClass().getSimpleName()));
        }
    }

    private NodeResult interrupted(List<Map<String, Object>> trace, int step, int calls, int nextTool, String message) {
        return new NodeResult(NodeStatus.FAILED, Map.of("resumeState", snapshot(trace, step, calls, nextTool)),
                null, TokenUsage.ZERO, null, trace, message);
    }

    private Map<String, Object> snapshot(List<Map<String, Object>> trace, int step, int calls, int nextTool) {
        return ImmutableValues.map(Map.of("nextStep", step, "toolCalls", calls, "nextTool", nextTool, "trace", trace));
    }
}

