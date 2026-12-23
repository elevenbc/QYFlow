package com.qyflow.engine.streaming;

import java.util.Map;
import java.util.function.Consumer;

/** Sequence allocation and submission share a lock, so concurrent producers preserve ordering. */
public final class RunEvents {
    private final String runId;
    private final Consumer<RunEvent> sink;
    private long sequence;
    public RunEvents(String runId, Consumer<RunEvent> sink) {
        this.runId = runId;
        this.sink = sink;
    }
    public synchronized void emit(String type, String nodeId, Map<String, Object> payload) {
        sink.accept(new RunEvent(++sequence, runId, type, nodeId, payload, System.currentTimeMillis()));
    }
}

