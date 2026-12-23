package com.qyflow.engine.storage;

import com.qyflow.engine.graph.*;
import java.util.*;

public final class DemoWorkflows {
    private DemoWorkflows() {}
    public static List<WorkflowSpec> all() { return List.of(research(), diamond(), react()); }

    public static WorkflowSpec research() {
        return new WorkflowSpec("demo-multi-agent-research", "多 Agent 并行投研分析",
                "技术、风险和市场分析并行执行，汇总形成投研报告。", 1, List.of(
                node("start", NodeType.START, "开始", 0, 160, Map.of()),
                llm("tech_agent", "技术分析 Agent", 260, 0, "技术分析：{{inputs.topic}}", 120, 750, Map.of()),
                llm("risk_agent", "风险分析 Agent", 260, 160, "风险分析：{{inputs.topic}}", 120, 750, Map.of()),
                llm("market_agent", "市场分析 Agent", 260, 320, "市场分析：{{inputs.topic}}", 120, 750, Map.of()),
                llm("report_agent", "汇总报告 Agent", 550, 160,
                        "综合报告：{{nodes.tech_agent.output}}\n{{nodes.risk_agent.output}}\n{{nodes.market_agent.output}}", 30, 60, Map.of()),
                node("end", NodeType.END, "输出报告", 820, 160, Map.of("template", "{{nodes.report_agent.output}}"))
        ), List.of(edge("start", "tech_agent"), edge("start", "risk_agent"), edge("start", "market_agent"),
                edge("tech_agent", "report_agent"), edge("risk_agent", "report_agent"),
                edge("market_agent", "report_agent"), edge("report_agent", "end")), Map.of("demo", true));
    }

    public static WorkflowSpec diamond() {
        return new WorkflowSpec("demo-diamond-fallback", "菱形并发 + 异常补偿 DAG",
                "设置 inputs.failA=true 触发异常补偿，合流节点只执行一次。", 1, List.of(
                node("start", NodeType.START, "开始", 0, 150, Map.of()),
                llm("a", "主分析分支 A", 220, 40, "主分析：{{inputs.topic}}", 40, 400, Map.of("failWhen", "{{inputs.failA}}")),
                llm("b", "辅助分析分支 B", 220, 260, "辅助分析：{{inputs.topic}}", 40, 400, Map.of()),
                llm("c", "补偿降级节点 C", 440, 0, "补偿分析：{{inputs.topic}}", 30, 150, Map.of()),
                llm("j", "合流汇总 J", 670, 150, "汇总：{{nodes.a.output}} {{nodes.b.output}} {{nodes.c.output}}", 30, 80, Map.of()),
                node("end", NodeType.END, "结束", 900, 150, Map.of("template", "{{nodes.j.output}}"))
        ), List.of(edge("start", "a"), edge("start", "b"), edge("a", "j"), edge("b", "j"), edge("c", "j"),
                new EdgeSpec("a-c", "a", "c", EdgeKind.ON_ERROR, "失败补偿"), edge("j", "end")), Map.of("demo", true));
    }

    public static WorkflowSpec react() {
        return new WorkflowSpec("demo-react-agent", "受控 ReAct Agent 智能体",
                "原生工具调用、审批和执行轨迹，质量门决定结果。", 1, List.of(
                node("start", NodeType.START, "开始", 0, 100, Map.of()),
                node("agent", NodeType.AGENT_GRAPH, "ReAct Agent", 220, 100, Map.of("task", "{{inputs.topic}}",
                        "maxSteps", 4, "maxToolCalls", 2, "tools", List.of("search", "risk_check"), "requireApproval", false)),
                node("gate", NodeType.CONDITION, "质量门", 440, 100,
                        Map.of("left", "{{nodes.agent.output}}", "operator", "notEmpty")),
                node("end", NodeType.END, "通过", 680, 0, Map.of("template", "{{nodes.agent.output}}")),
                node("review", NodeType.END, "需要复核", 680, 220, Map.of("template", "需要复核"))
        ), List.of(edge("start", "agent"), edge("agent", "gate"),
                new EdgeSpec("gate-end", "gate", "end", EdgeKind.TRUE_BRANCH, "通过"),
                new EdgeSpec("gate-review", "gate", "review", EdgeKind.FALSE_BRANCH, "复核")), Map.of("demo", true));
    }

    public static NodeSpec node(String id, NodeType type, String name, double x, double y, Map<String, Object> config) {
        return new NodeSpec(id, type, name, new Position(x, y), config, RetryPolicy.NONE, null);
    }

    public static NodeSpec llm(String id, String name, double x, double y, String prompt, int ttft, int stream, Map<String, Object> extra) {
        Map<String, Object> config = new LinkedHashMap<>(Map.of("prompt", prompt, "ttftMs", ttft, "streamMs", stream));
        config.putAll(extra);
        return node(id, NodeType.LLM, name, x, y, config);
    }

    public static EdgeSpec edge(String source, String target) {
        return new EdgeSpec(source + "-" + target, source, target, EdgeKind.NORMAL, null);
    }
}

