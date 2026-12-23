package com.qyflow.engine.nodes;

import com.qyflow.engine.admission.ModelAdmissionService;
import com.qyflow.engine.graph.*;
import com.qyflow.engine.runtime.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import java.util.*;
import java.util.function.Consumer;

@Component
public class LlmNodeHandler implements NodeHandler {
    @FunctionalInterface
    private interface Invocation {
        ModelClient.Completion complete(String pool, String nodeId, NodeContext context, ModelClient.Request request,
                                        Consumer<String> token) throws Exception;
    }

    private final Invocation invocation;
    private final EngineProperties properties;

    @Autowired
    public LlmNodeHandler(GuardedModelExecutor guarded, EngineProperties properties) {
        this(guarded::complete, properties);
    }

    public LlmNodeHandler(ModelClient client, EngineProperties properties) {
        this((pool, nodeId, context, request, token) -> client.complete(request, context.cancellation(), token), properties);
    }

    private LlmNodeHandler(Invocation invocation, EngineProperties properties) {
        this.invocation = invocation;
        this.properties = properties;
    }
    public NodeType supportedType() { return NodeType.LLM; }

    public NodeResult execute(NodeSpec node, NodeContext ctx) throws Exception {
        Map<String, Object> config = node.config();
        if (NodeConfig.bool(config, "simulateFailure", false)
                || Boolean.TRUE.equals(ctx.templates().resolve(config.get("failWhen")))) {
            return NodeResult.failed("Configured demo failure");
        }
        ModelClient.Completion completion = generate(node, ctx, ctx.templates().text(config.getOrDefault("prompt", "{{inputs.topic}}")));
        return new NodeResult(NodeStatus.SUCCEEDED, Map.of("output", completion.content(), "content", completion.content()),
                completion.content(), completion.usage(), null, List.of(), null);
    }

    ModelClient.Completion generate(NodeSpec node, NodeContext ctx, String prompt) throws Exception {
        Map<String, Object> config = node.config();
        Map<String, Object> model = new LinkedHashMap<>(config);
        model.putAll(NodeConfig.map(config.get("model")));
        if (config.get("model") instanceof String modelName) model.put("name", modelName);
        String endpoint = NodeConfig.text(model, "endpoint", properties.modelEndpoint());
        ModelClient.Request request = new ModelClient.Request(NodeConfig.text(model, "provider", ""),
                endpoint, NodeConfig.text(model, "apiKey", properties.modelApiKey()),
                NodeConfig.text(model, "name", model.get("model") instanceof String name ? name : properties.modelName()),
                ctx.templates().text(config.getOrDefault("systemPrompt", "")),
                prompt, NodeConfig.integer(model, "ttftMs", 100), NodeConfig.integer(model, "streamMs", 500));
        String pool = NodeConfig.text(model, "modelPool", ModelAdmissionService.DEFAULT_POOL);
        return invocation.complete(pool, node.id(), ctx, request, delta -> ctx.emitToken(node.id(), delta));
    }
}

