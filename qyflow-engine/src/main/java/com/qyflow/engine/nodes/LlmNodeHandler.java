package com.qyflow.engine.nodes;

import com.qyflow.engine.graph.*;
import com.qyflow.engine.runtime.*;
import org.springframework.stereotype.Component;
import java.util.*;

@Component
public class LlmNodeHandler implements NodeHandler {
    private final ModelClient client;
    private final EngineProperties properties;
    public LlmNodeHandler(ModelClient client, EngineProperties properties) {
        this.client = client;
        this.properties = properties;
    }
    public NodeType supportedType() { return NodeType.LLM; }

    public NodeResult execute(NodeSpec node, NodeContext ctx) throws Exception {
        Map<String, Object> config = node.config();
        if (NodeConfig.bool(config, "simulateFailure", false)
                || Boolean.TRUE.equals(ctx.templates().resolve(config.get("failWhen")))) {
            return NodeResult.failed("Configured demo failure");
        }
        Map<String, Object> model = new LinkedHashMap<>(config);
        model.putAll(NodeConfig.map(config.get("model")));
        if (config.get("model") instanceof String modelName) model.put("name", modelName);
        String endpoint = NodeConfig.text(model, "endpoint", properties.modelEndpoint());
        ModelClient.Request request = new ModelClient.Request(NodeConfig.text(model, "provider", ""),
                endpoint, NodeConfig.text(model, "apiKey", properties.modelApiKey()),
                NodeConfig.text(model, "name", model.get("model") instanceof String name ? name : properties.modelName()),
                ctx.templates().text(config.getOrDefault("systemPrompt", "")),
                ctx.templates().text(config.getOrDefault("prompt", "{{inputs.topic}}")),
                NodeConfig.integer(model, "ttftMs", 100), NodeConfig.integer(model, "streamMs", 500));
        ModelClient.Completion completion = client.complete(request, ctx.cancellation(), delta -> ctx.emitToken(node.id(), delta));
        return new NodeResult(NodeStatus.SUCCEEDED, Map.of("output", completion.content(), "content", completion.content()),
                completion.content(), completion.usage(), null, List.of(), null);
    }
}

