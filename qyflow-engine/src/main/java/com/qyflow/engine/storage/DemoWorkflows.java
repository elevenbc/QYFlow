package com.qyflow.engine.storage;

import com.qyflow.engine.graph.*;
import java.util.*;

public final class DemoWorkflows {
    private DemoWorkflows() {}
    public static List<WorkflowSpec> all() {
        return List.of(research(), ecommerceAftersale(), sreIncidentTriage(), codePrReview(), diamond(), react(), aiPodcast());
    }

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
                edge("market_agent", "report_agent"), edge("report_agent", "end")),
                Map.of("demo", true, "category", "多 Agent 并行",
                        "sampleInput", Map.of("topic", "2026 边缘 AI 芯片产业链分析")));
    }

    public static WorkflowSpec ecommerceAftersale() {
        return new WorkflowSpec("demo-ecommerce-aftersale", "电商智能售后与风控工单",
                "并行查询订单与识别客诉情绪；金额 > 500 走 ReAct 风控复核（支持异常降级人工），否则走极速自动退款。", 1, List.of(
                node("start", NodeType.START, "接收售后工单", 0, 180, Map.of()),
                node("order_lookup", NodeType.HTTP_TOOL, "查询订单与物流", 240, 70, Map.of(
                        "url", "mock-tool://order-center/query?orderId={{inputs.orderId}}", "method", "GET")),
                llm("intent_classify", "客诉情绪与意图识别", 240, 290,
                        "识别工单 {{inputs.orderId}} 的客户诉求与情绪等级：{{inputs.issue}}", 80, 280, Map.of()),
                node("amount_gate", NodeType.CONDITION, "大额风控门槛 (>500)", 500, 180, Map.of(
                        "left", "{{inputs.amount}}", "operator", "gt", "right", 500)),
                node("fraud_agent", NodeType.AGENT_GRAPH, "ReAct 风控核查 Agent", 760, 60, Map.of(
                        "task", "核查订单 {{inputs.orderId}}（金额 {{inputs.amount}} 元）的退货风险：{{inputs.issue}}",
                        "maxSteps", 4, "maxToolCalls", 2, "tools", List.of("search", "risk_check"), "requireApproval", false)),
                llm("senior_decision", "资深专家定责决策", 1020, 60,
                        "结合订单信息 {{nodes.order_lookup.output}} 与风控核查 {{nodes.fraud_agent.output}} 输出定责方案",
                        70, 240, Map.of("failWhen", "{{inputs.failDecision}}")),
                llm("manual_fallback", "人工升级降级工单", 1020, 200,
                        "模型决策异常，为订单 {{inputs.orderId}} 生成人工加急复核工单摘要", 40, 120, Map.of()),
                node("fast_refund_api", NodeType.HTTP_TOOL, "极速自动退款接口", 760, 320, Map.of(
                        "url", "mock-tool://refund-gateway/auto?orderId={{inputs.orderId}}&amount={{inputs.amount}}", "method", "POST")),
                llm("reply_writer", "生成客户回复与回执", 1290, 180,
                        "整合客诉情绪 {{nodes.intent_classify.output}} 与处理结果 {{nodes.senior_decision.output}} {{nodes.manual_fallback.output}} {{nodes.fast_refund_api.output}}，输出最终客户回复",
                        60, 180, Map.of()),
                node("end", NodeType.END, "工单闭环输出", 1540, 180, Map.of("template", "{{nodes.reply_writer.output}}"))
        ), List.of(
                edge("start", "order_lookup"),
                edge("start", "intent_classify"),
                edge("order_lookup", "amount_gate"),
                edge("intent_classify", "amount_gate"),
                new EdgeSpec("amount_gate-fraud_agent", "amount_gate", "fraud_agent", EdgeKind.TRUE_BRANCH, "金额 > 500 · 风控核查"),
                new EdgeSpec("amount_gate-fast_refund_api", "amount_gate", "fast_refund_api", EdgeKind.FALSE_BRANCH, "小额极速退款"),
                edge("fraud_agent", "senior_decision"),
                new EdgeSpec("senior_decision-manual_fallback", "senior_decision", "manual_fallback", EdgeKind.ON_ERROR, "异常转人工"),
                edge("senior_decision", "reply_writer"),
                edge("manual_fallback", "reply_writer"),
                edge("fast_refund_api", "reply_writer"),
                edge("reply_writer", "end")
        ), Map.of("demo", true, "category", "电商风控",
                "sampleInput", Map.of(
                        "orderId", "ORD-20261223-8842",
                        "amount", 1299,
                        "issue", "收到商品外包装破损且配件缺失，申请退货退款",
                        "failDecision", false)));
    }

    public static WorkflowSpec sreIncidentTriage() {
        return new WorkflowSpec("demo-sre-incident-triage", "生产故障并行排查与应急响应",
                "三路并行拉取监控、分析错误日志（含异常降级）与 ReAct 变更溯源，汇总根因后按告警级别自动分流。", 1, List.of(
                node("start", NodeType.START, "接收线上告警", 0, 190, Map.of()),
                node("metrics_fetch", NodeType.HTTP_TOOL, "拉取 Prometheus 指标", 240, 30, Map.of(
                        "url", "mock-tool://prometheus/query?service={{inputs.service}}", "method", "GET")),
                llm("perf_agent", "性能瓶颈诊断 Agent", 490, 30,
                        "分析服务 {{inputs.service}} 监控指标 {{nodes.metrics_fetch.output}} 与现象 {{inputs.symptom}}", 90, 320, Map.of()),
                llm("logs_agent", "日志堆栈模式分析", 240, 190,
                        "聚类服务 {{inputs.service}} 异常堆栈并定位报错根因：{{inputs.symptom}}",
                        90, 360, Map.of("failWhen", "{{inputs.failLogAgent}}")),
                llm("log_fallback", "规则日志摘要降级", 490, 190,
                        "日志分析超时/异常，回退关键词摘要：{{inputs.service}} · {{inputs.symptom}}", 40, 110, Map.of()),
                node("change_audit", NodeType.AGENT_GRAPH, "ReAct 变更溯源 Agent", 360, 350, Map.of(
                        "task", "检索服务 {{inputs.service}} 近 2 小时发布记录与配置变更风险",
                        "maxSteps", 3, "maxToolCalls", 2, "tools", List.of("search", "risk_check"), "requireApproval", false)),
                llm("rca_synthesizer", "根因综合定级 (RCA)", 760, 190,
                        "综合性能诊断 {{nodes.perf_agent.output}}、日志分析 {{nodes.logs_agent.output}} {{nodes.log_fallback.output}} 与变更溯源 {{nodes.change_audit.output}}，输出根因与止损步骤",
                        70, 240, Map.of()),
                node("severity_gate", NodeType.CONDITION, "是否 P0 级故障", 1020, 190, Map.of(
                        "left", "{{inputs.severity}}", "operator", "equals", "right", "P0")),
                node("oncall_dispatch", NodeType.HTTP_TOOL, "触发 On-Call 告警升级", 1270, 80, Map.of(
                        "url", "mock-tool://pagerduty/trigger?service={{inputs.service}}&severity={{inputs.severity}}", "method", "POST")),
                node("end_p0", NodeType.END, "输出 P0 应急预案", 1520, 80, Map.of(
                        "template", "【P0 应急已升级】{{nodes.oncall_dispatch.output}}\n\n{{nodes.rca_synthesizer.output}}")),
                node("end_normal", NodeType.END, "输出常规排查工单", 1270, 300, Map.of(
                        "template", "【常规告警归档】\n{{nodes.rca_synthesizer.output}}"))
        ), List.of(
                edge("start", "metrics_fetch"),
                edge("metrics_fetch", "perf_agent"),
                edge("start", "logs_agent"),
                new EdgeSpec("logs_agent-log_fallback", "logs_agent", "log_fallback", EdgeKind.ON_ERROR, "日志降级"),
                edge("start", "change_audit"),
                edge("perf_agent", "rca_synthesizer"),
                edge("logs_agent", "rca_synthesizer"),
                edge("log_fallback", "rca_synthesizer"),
                edge("change_audit", "rca_synthesizer"),
                edge("rca_synthesizer", "severity_gate"),
                new EdgeSpec("severity_gate-oncall_dispatch", "severity_gate", "oncall_dispatch", EdgeKind.TRUE_BRANCH, "P0 紧急升级"),
                edge("oncall_dispatch", "end_p0"),
                new EdgeSpec("severity_gate-end_normal", "severity_gate", "end_normal", EdgeKind.FALSE_BRANCH, "P1/P2 常规工单")
        ), Map.of("demo", true, "category", "智能运维 SRE",
                "sampleInput", Map.of(
                        "service", "payment-gateway",
                        "severity", "P0",
                        "symptom", "14:20 起 P99 延迟从 45ms 飙升至 1850ms，伴随 Redis 连接超时告警",
                        "failLogAgent", false)));
    }

    public static WorkflowSpec codePrReview() {
        return new WorkflowSpec("demo-code-pr-review", "企业级 PR 四路并行代码评审",
                "四路并行执行 PR Diff 拉取、安全审计、并发性能审查与代码规范评审，汇总结论并按准入门禁决策。", 1, List.of(
                node("start", NodeType.START, "接收 PR 事件", 0, 220, Map.of()),
                node("pr_diff_tool", NodeType.HTTP_TOOL, "拉取 PR Diff 变更", 250, 20, Map.of(
                        "url", "mock-tool://git-server/pr-diff?repo={{inputs.repo}}&pr={{inputs.prId}}", "method", "GET")),
                llm("security_reviewer", "安全审计 Agent", 250, 150,
                        "审查 {{inputs.repo}}#{{inputs.prId}} 安全漏洞（SQL 注入/SSRF/越权）：{{inputs.summary}}", 90, 420, Map.of()),
                llm("perf_reviewer", "并发与性能审查 Agent", 250, 290,
                        "审查 {{inputs.repo}}#{{inputs.prId}} 并发安全、锁竞争与内存泄漏：{{inputs.summary}}", 90, 420, Map.of()),
                llm("style_reviewer", "架构与可测试性审查", 250, 430,
                        "审查 {{inputs.repo}}#{{inputs.prId}} 分层边界、异常处理与单测覆盖：{{inputs.summary}}", 90, 420, Map.of()),
                llm("review_summary", "合并评审结论 Agent", 560, 220,
                        "汇总 Diff {{nodes.pr_diff_tool.output}} 与三路评审：\n安全：{{nodes.security_reviewer.output}}\n并发：{{nodes.perf_reviewer.output}}\n规范：{{nodes.style_reviewer.output}}",
                        60, 200, Map.of()),
                node("merge_gate", NodeType.CONDITION, "严格拦截门禁", 830, 220, Map.of(
                        "left", "{{inputs.blockOnHighRisk}}", "operator", "equals", "right", true)),
                node("end_block", NodeType.END, "拦截合入 · 待修复", 1090, 110, Map.of(
                        "template", "【MR 拦截：请修复建议项后再合入】\n{{nodes.review_summary.output}}")),
                node("end_approve", NodeType.END, "评审通过 · 允许合并", 1090, 330, Map.of(
                        "template", "【MR 通过：准许合入主干】\n{{nodes.review_summary.output}}"))
        ), List.of(
                edge("start", "pr_diff_tool"),
                edge("start", "security_reviewer"),
                edge("start", "perf_reviewer"),
                edge("start", "style_reviewer"),
                edge("pr_diff_tool", "review_summary"),
                edge("security_reviewer", "review_summary"),
                edge("perf_reviewer", "review_summary"),
                edge("style_reviewer", "review_summary"),
                edge("review_summary", "merge_gate"),
                new EdgeSpec("merge_gate-end_block", "merge_gate", "end_block", EdgeKind.TRUE_BRANCH, "严格拦截"),
                new EdgeSpec("merge_gate-end_approve", "merge_gate", "end_approve", EdgeKind.FALSE_BRANCH, "允许合入")
        ), Map.of("demo", true, "category", "研发效能",
                "sampleInput", Map.of(
                        "repo", "qyflow/core-engine",
                        "prId", "PR-418",
                        "summary", "重构 Redis Lua 并发准入与跨实例取消链路",
                        "blockOnHighRisk", false)));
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
                new EdgeSpec("a-c", "a", "c", EdgeKind.ON_ERROR, "失败补偿"), edge("j", "end")),
                Map.of("demo", true, "category", "容错合流",
                        "sampleInput", Map.of("topic", "分布式事务一致性评估", "failA", false)));
    }

    public static WorkflowSpec react() {
        return new WorkflowSpec("demo-react-agent", "受控 ReAct Agent 智能体",
                "原生工具调用、审批和执行轨迹，质量门决定结果。设置输入 requireApproval=true 且 approved=false 可演示审批恢复。", 1, List.of(
                node("start", NodeType.START, "开始", 0, 100, Map.of()),
                node("agent", NodeType.AGENT_GRAPH, "ReAct Agent", 220, 100, Map.of("task", "{{inputs.topic}}",
                        "maxSteps", 4, "maxToolCalls", 2, "tools", List.of("search", "risk_check"), "requireApproval", false)),
                node("gate", NodeType.CONDITION, "质量门", 440, 100,
                        Map.of("left", "{{nodes.agent.output}}", "operator", "notEmpty")),
                node("end", NodeType.END, "通过", 680, 0, Map.of("template", "{{nodes.agent.output}}")),
                node("review", NodeType.END, "需要复核", 680, 220, Map.of("template", "需要复核"))
        ), List.of(edge("start", "agent"), edge("agent", "gate"),
                new EdgeSpec("gate-end", "gate", "end", EdgeKind.TRUE_BRANCH, "通过"),
                new EdgeSpec("gate-review", "gate", "review", EdgeKind.FALSE_BRANCH, "复核")),
                Map.of("demo", true, "category", "ReAct 智能体",
                        "sampleInput", Map.of("topic", "评估跨境支付系统的合规与风控要点")));
    }

    public static WorkflowSpec aiPodcast() {
        return new WorkflowSpec("demo-ai-podcast-studio", "AI 播客创作与超拟人语音合成",
                "并行提炼背景资料与观点金句，改写口播稿，合成可播放音频并生成节目简介。", 1, List.of(
                node("start", NodeType.START, "输入播客主题", 0, 160, Map.of()),
                llm("research_agent", "背景资料提炼 Agent", 260, 60,
                        "{{inputs.topic}}", 90, 320, Map.of("systemPrompt", "你是中文播客的背景资料研究员，提炼关键背景与讨论角度。")),
                llm("insight_agent", "犀利观点与金句 Agent", 260, 260,
                        "{{inputs.topic}}", 90, 320, Map.of("systemPrompt", "你是中文播客的观点与金句编辑，提炼有洞察的观点与一句金句。")),
                llm("script_agent", "播客口播稿改写 Agent", 530, 160,
                        "主题：{{inputs.topic}}\n风格：{{inputs.style}}\n资料：{{nodes.research_agent.output}}\n金句：{{nodes.insight_agent.output}}",
                        70, 260, Map.of("systemPrompt", "你是中文播客的口播稿编辑，根据主题、风格、资料和金句写一段引人入胜的主持人与嘉宾对谈。")),
                node("tts_audio", NodeType.TTS_AUDIO, "超拟人语音合成", 800, 60, Map.of(
                        "provider", "mock", "voice", "Cherry", "speed", 1.0, "text", "{{nodes.script_agent.output}}")),
                llm("show_notes", "节目简介 Agent", 800, 260, "{{nodes.script_agent.output}}", 40, 100,
                        Map.of("systemPrompt", "你是中文播客的节目简介编辑，从口播稿提炼简介与收听要点。")),
                node("end", NodeType.END, "输出播客稿与音频", 1070, 160, Map.of("template",
                        "{{nodes.script_agent.output}}\n\n音频：{{nodes.tts_audio.audioUrl}}\n节目简介：{{nodes.show_notes.output}}"))
        ), List.of(edge("start", "research_agent"), edge("start", "insight_agent"),
                edge("research_agent", "script_agent"), edge("insight_agent", "script_agent"),
                edge("script_agent", "tts_audio"), edge("script_agent", "show_notes"),
                edge("tts_audio", "end"), edge("show_notes", "end")),
                Map.of("demo", true, "category", "AI 内容创作", "sampleInput", Map.of(
                        "topic", "2026 多 Agent 工作流架构演进与工程落地", "style", "轻松深度对谈")));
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

