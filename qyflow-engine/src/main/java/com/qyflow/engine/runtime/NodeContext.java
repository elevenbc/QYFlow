package com.qyflow.engine.runtime;

import java.util.*;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

/** An attempt receives only a read-only snapshot and attempt-scoped event/cancellation capabilities. */
public final class NodeContext {
    private final String runId;
    private final int attemptId;
    private final Map<String, Object> inputs;
    private final TemplateResolver templates;
    private final Cancellation cancellation;
    private final BiConsumer<String, String> tokens;
    private final Consumer<Map<String, Object>> checkpoints;

    public NodeContext(RunState state, int attemptId, Cancellation cancellation, BiConsumer<String, String> tokens) {
        this(state, attemptId, cancellation, tokens, checkpoint -> {});
    }

    public NodeContext(RunState state, int attemptId, Cancellation cancellation, BiConsumer<String, String> tokens,
                       Consumer<Map<String, Object>> checkpoints) {
        this.runId = state.runId();
        this.attemptId = attemptId;
        this.inputs = state.inputs();
        this.templates = new TemplateResolver(state);
        this.cancellation = cancellation;
        this.tokens = tokens;
        this.checkpoints = checkpoints;
    }
    public String runId() { return runId; }
    public int attemptId() { return attemptId; }
    public Map<String, Object> inputs() { return inputs; }
    public TemplateResolver templates() { return templates; }
    public Cancellation cancellation() { return cancellation; }
    public void checkCancelled() { cancellation.check(); }
    public void emitToken(String nodeId, String delta) {
        cancellation.check();
        if (delta != null && !delta.isEmpty()) tokens.accept(nodeId, delta);
    }

    public void checkpoint(Map<String, Object> snapshot) {
        cancellation.check();
        checkpoints.accept(snapshot);
    }
}

