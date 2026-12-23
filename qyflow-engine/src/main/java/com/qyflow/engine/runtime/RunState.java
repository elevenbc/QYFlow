package com.qyflow.engine.runtime;

import com.qyflow.engine.graph.ImmutableValues;
import com.qyflow.engine.nodes.GuardedModelExecutor;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

public final class RunState {
    private final String runId, workflowId, tenantId;
    private final int revision;
    private final GuardedModelExecutor.Scope modelScope;
    private volatile Map<String, Object> inputs;
    private final Map<String, NodeExecutionRecord> outputs = new ConcurrentHashMap<>();
    private final Cancellation cancellation = new Cancellation();
    private final AtomicReference<CancelReason> cancelReason = new AtomicReference<>();
    private final Instant startedAt = Instant.now();
    private volatile Instant finishedAt;

    public RunState(String runId, String workflowId, int revision, String tenantId, Map<String, Object> inputs) {
        this(runId, workflowId, revision, tenantId, inputs, null);
    }

    RunState(String runId, String workflowId, int revision, String tenantId, Map<String, Object> inputs,
             GuardedModelExecutor.Scope modelScope) {
        this.runId = Objects.requireNonNull(runId);
        this.modelScope = modelScope;
        this.workflowId = workflowId;
        this.revision = revision;
        this.tenantId = tenantId;
        this.inputs = ImmutableValues.map(inputs);
    }
    public String runId() { return runId; }
    public String workflowId() { return workflowId; }
    GuardedModelExecutor.Scope modelScope() { return modelScope; }
    public int revision() { return revision; }
    public String tenantId() { return tenantId; }
    public Map<String, Object> inputs() { return inputs; }
    public Map<String, NodeExecutionRecord> outputs() { return Map.copyOf(outputs); }
    public Cancellation cancellation() { return cancellation; }
    public boolean cancelled() { return cancellation.isCancelled(); }
    public CancelReason cancelReason() { return cancelReason.get(); }
    public Instant startedAt() { return startedAt; }
    public Instant finishedAt() { return finishedAt; }

    public synchronized boolean cancel(CancelReason reason) {
        if (finishedAt != null || !cancelReason.compareAndSet(null, reason)) return false;
        cancellation.cancel();
        return true;
    }

    public synchronized void finish() { finishedAt = Instant.now(); }

    public void accept(NodeExecutionRecord record) {
        if (outputs.putIfAbsent(record.nodeId(), record) != null) {
            throw new IllegalStateException("Node already accepted: " + record.nodeId());
        }
    }

    public void acceptStart(NodeExecutionRecord record) {
        accept(record);
        if (record.status() == NodeStatus.SUCCEEDED) inputs = ImmutableValues.map(record.outputs());
    }
}

