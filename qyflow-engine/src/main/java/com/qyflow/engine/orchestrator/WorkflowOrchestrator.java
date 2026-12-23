package com.qyflow.engine.orchestrator;

import com.qyflow.engine.graph.*;
import com.qyflow.engine.nodes.ModelClient;
import com.qyflow.engine.runtime.*;
import com.qyflow.engine.storage.JsonCodec;
import org.springframework.stereotype.Service;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;

@Service
public class WorkflowOrchestrator {
    public record DraftRequest(String requirement, Map<String, Object> model) {}
    public record Validation(boolean valid, List<String> errors, List<String> warnings, List<String> topologyOrder) {}
    public record Draft(WorkflowSpec spec, String explanation, List<String> warnings, Validation validationStatus) {}
    private final GraphCompiler compiler;
    private final ModelClient modelClient;
    private final JsonCodec json;
    private final EngineProperties properties;
    private final EngineExecutors pools;

    public WorkflowOrchestrator(GraphCompiler compiler, ModelClient modelClient, JsonCodec json,
                                EngineProperties properties, EngineExecutors pools) {
        this.compiler = compiler;
        this.modelClient = modelClient;
        this.json = json;
        this.properties = properties;
        this.pools = pools;
    }

    public Validation validate(WorkflowSpec spec) {
        try {
            CompiledPlan plan = compiler.compile(spec);
            List<String> warnings = new ArrayList<>();
            for (NodeSpec node : plan.nodes().values()) {
                if (node.type() != NodeType.END && plan.outgoing().get(node.id()).isEmpty()) warnings.add("Terminal non-END node: " + node.id());
                if (node.type() == NodeType.CONDITION && plan.outgoing().get(node.id()).stream()
                        .noneMatch(edge -> edge.kind() == EdgeKind.TRUE_BRANCH || edge.kind() == EdgeKind.FALSE_BRANCH)) {
                    warnings.add("Condition has no branch edges: " + node.id());
                }
            }
            return new Validation(true, List.of(), warnings, plan.topologyOrder());
        } catch (GraphCompiler.ValidationException ex) {
            return new Validation(false, ex.errors(), List.of(), List.of());
        } catch (IllegalArgumentException ex) {
            return new Validation(false, List.of(ex.getMessage()), List.of(), List.of());
        }
    }

    public Draft draft(DraftRequest request) throws Exception {
        if (request == null || request.requirement() == null || request.requirement().isBlank()) throw new IllegalArgumentException("requirement is required");
        Map<String, Object> model = request.model() == null ? Map.of() : request.model();
        String endpoint = Objects.toString(model.get("endpoint"), properties.modelEndpoint());
        String key = Objects.toString(model.get("apiKey"), properties.modelApiKey());
        boolean real = endpoint != null && !endpoint.startsWith("mock://") && key != null && !key.isBlank()
                && !"mock".equalsIgnoreCase(Objects.toString(model.get("provider"), ""));
        if (real) {
            WorkflowSpec spec = generateWithModel(request.requirement(), endpoint, key, model);
            Validation validation = validate(spec);
            if (!validation.valid()) throw new GraphCompiler.ValidationException(validation.errors());
            return new Draft(spec, "Generated from the requirement using the configured model.", validation.warnings(), validation);
        }
        WorkflowSpec spec = generateOffline(request.requirement());
        Validation validation = validate(spec);
        return new Draft(spec, "根据需求识别分析、工具、审批及分支意图，生成可执行 DAG。",
                validation.warnings(), validation);
    }

    private WorkflowSpec generateWithModel(String requirement, String endpoint, String key, Map<String, Object> model) throws Exception {
        String system = """
                Return exactly one JSON object, with no Markdown. Use this schema:
                {"id":"string","name":"string","description":"string","schemaVersion":1,
                 "nodes":[{"id":"unique string","type":"START|END|LLM|HTTP_TOOL|CONDITION|AGENT_GRAPH|TTS_AUDIO",
                 "name":"string","position":{"x":0,"y":0},"config":{},
                 "retry":{"maxRetries":0,"backoffMs":0,"fallbackOnError":false},"timeoutMs":30000}],
                 "edges":[{"id":"unique string","source":"node id","target":"node id",
                 "kind":"NORMAL|TRUE_BRANCH|FALSE_BRANCH|ON_ERROR","conditionLabel":null}],"metadata":{}}
                Exactly one START, at least one END, all nodes reachable from START, no cycles or self loops.
                Only CONDITION nodes may originate TRUE_BRANCH and FALSE_BRANCH.
                Use config.prompt for LLM, config.template for END, HTTP_TOOL config.url and config.method,
                CONDITION config.left, config.operator, config.right; operators contains, equals, notEquals,
                gt, lt, isEmpty, notEmpty. AGENT_GRAPH config.task, maxSteps, maxToolCalls, tools (search,
                risk_check, calculator, echo), requireApproval. Reference inputs as {{inputs.topic}} and
                prior results as {{nodes.nodeId.output}}. Use mock-tool:// URLs when no endpoint is specified.
                For podcast, speech synthesis, dubbing, or audio requirements include TTS_AUDIO with
                config.text referencing the script, provider mock, voice Cherry, speed 1.0 and format wav.
                """;
        Cancellation cancellation = new Cancellation();
        Future<ModelClient.Completion> result = pools.timedNodeExecutor.submit(() -> modelClient.complete(
                new ModelClient.Request("openai", endpoint, key, Objects.toString(model.get("name"), Objects.toString(model.get("model"), properties.modelName())),
                        system, requirement, 0, 0), cancellation, token -> {}));
        try {
            return json.read(result.get(properties.defaultTimeoutMs(), TimeUnit.MILLISECONDS).content().strip(), WorkflowSpec.class);
        } finally {
            cancellation.cancel();
            result.cancel(true);
        }
    }

    private WorkflowSpec generateOffline(String requirement) {
        String lower = requirement.toLowerCase(Locale.ROOT);
        boolean parallel = matches(lower, "parallel", "multi-agent", "multi agent", "并行", "多agent", "多智能体", "投研", "并发");
        boolean http = matches(lower, "http", "api", "接口", "请求", "数据抓取");
        boolean agent = matches(lower, "react", "tool calls", "智能体", "工具调用", "agent graph");
        boolean approval = matches(lower, "approval", "审批", "人工审核", "人工确认");
        boolean conditional = matches(lower, "condition", "if ", "risk", "条件", "分支", "风险", "质量门");
        boolean audio = matches(lower, "播客", "语音合成", "音频", "tts", "配音", "podcast", "speech synthesis", "dubbing", "audio");
        Builder graph = new Builder();
        String previous = graph.add("start", NodeType.START, "开始", 0, Map.of());
        int column = 1;
        if (approval) {
            String gate = graph.add("approval", NodeType.CONDITION, "审批门", column++,
                    Map.of("left", "{{inputs.approved}}", "operator", "equals", "right", true));
            graph.link(previous, gate, EdgeKind.NORMAL);
            String review = graph.add("approval_review", NodeType.END, "等待审批", column, 420, Map.of("template", "需要审批"));
            graph.link(gate, review, EdgeKind.FALSE_BRANCH);
            previous = gate;
        }
        if (http) {
            String tool = graph.add("http", NodeType.HTTP_TOOL, "获取数据", column++, Map.of("url", "mock-tool://research", "method", "GET"));
            graph.next(previous, tool);
            previous = tool;
        }
        if (parallel) {
            List<String> branches = new ArrayList<>();
            String source = previous;
            int branchColumn = column++;
            List<String> areas = audio ? List.of("背景资料", "观点与金句") : List.of("技术", "风险", "市场");
            for (String area : areas) {
                String id = "analysis_" + branches.size();
                String prompt = area + "分析：" + requirement + "\n{{inputs.topic}}" + (http ? "\n{{nodes.http.output}}" : "");
                graph.add(id, NodeType.LLM, area + "分析 Agent", branchColumn, branches.size() * 170, Map.of("prompt", prompt));
                graph.next(source, id);
                branches.add(id);
            }
            String branchResults = String.join("\n", branches.stream().map(id -> "{{nodes." + id + ".output}}").toList());
            previous = graph.add("report", NodeType.LLM, audio ? "播客口播稿改写 Agent" : "合流汇总", column++,
                    Map.of("prompt", audio ? "根据以下资料与金句写一段引人入胜的播客口播稿：\n" + branchResults : branchResults));
            for (String branch : branches) graph.link(branch, previous, EdgeKind.NORMAL);
        }
        if (agent) {
            String task = requirement + "\n{{inputs.topic}}" + (previous.equals("start") ? "" : "\n{{nodes." + previous + ".output}}");
            String id = graph.add("agent", NodeType.AGENT_GRAPH, "受控 Agent", column++,
                    Map.of("task", task, "maxSteps", 5, "maxToolCalls", 2, "tools", List.of("search", "risk_check"), "requireApproval", approval));
            graph.next(previous, id);
            previous = id;
        } else if (!parallel) {
            String id = graph.add("analysis", NodeType.LLM, audio ? "播客口播稿 Agent" : "分析", column++, Map.of("prompt", requirement + "\n{{inputs.topic}}"
                    + (http ? "\n{{nodes.http.output}}" : "")));
            graph.next(previous, id);
            previous = id;
        }
        String resultTemplate = "{{nodes." + previous + ".output}}";
        if (audio) {
            String tts = graph.add("tts_audio", NodeType.TTS_AUDIO, "超拟人语音合成", column++,
                    Map.of("text", resultTemplate, "provider", "mock", "voice", "Cherry", "speed", 1.0, "format", "wav"));
            graph.link(previous, tts, EdgeKind.NORMAL);
            previous = tts;
            resultTemplate += "\n音频：{{nodes.tts_audio.audioUrl}}";
        }
        if (conditional) {
            String gate = graph.add("gate", NodeType.CONDITION, "质量门", column++,
                    Map.of("left", resultTemplate, "operator", "notEmpty"));
            graph.link(previous, gate, EdgeKind.NORMAL);
            String end = graph.add("end", NodeType.END, "通过", column, 0, Map.of("template", resultTemplate));
            String review = graph.add("review", NodeType.END, "需要复核", column, 220, Map.of("template", "需要复核"));
            graph.link(gate, end, EdgeKind.TRUE_BRANCH);
            graph.link(gate, review, EdgeKind.FALSE_BRANCH);
        } else {
            String end = graph.add("end", NodeType.END, "输出", column, Map.of("template", resultTemplate));
            graph.link(previous, end, EdgeKind.NORMAL);
        }
        String id = "draft-" + UUID.nameUUIDFromBytes(requirement.getBytes(StandardCharsets.UTF_8));
        return new WorkflowSpec(id, "自然语言工作流", requirement, 1, graph.nodes, graph.edges, Map.of("generated", true));
    }

    private static boolean matches(String text, String... keywords) {
        return Arrays.stream(keywords).anyMatch(text::contains);
    }

    private static class Builder {
        final List<NodeSpec> nodes = new ArrayList<>();
        final List<EdgeSpec> edges = new ArrayList<>();
        String add(String id, NodeType type, String name, int column, Map<String, Object> config) {
            return add(id, type, name, column, 140, config);
        }
        String add(String id, NodeType type, String name, int column, int y, Map<String, Object> config) {
            nodes.add(new NodeSpec(id, type, name, new Position(column * 260, y), config, RetryPolicy.NONE, null));
            return id;
        }
        void link(String from, String to, EdgeKind kind) {
            edges.add(new EdgeSpec(from + "-" + to, from, to, kind, null));
        }
        void next(String from, String to) {
            link(from, to, from.equals("approval") ? EdgeKind.TRUE_BRANCH : EdgeKind.NORMAL);
        }
    }
}

