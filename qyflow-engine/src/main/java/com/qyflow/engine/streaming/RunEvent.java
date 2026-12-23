package com.qyflow.engine.streaming;

import java.util.*;

public record RunEvent(long seq, String runId, String type, String nodeId, Map<String, Object> payload, long timestampMs) {
    public RunEvent {
        payload = payload == null ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(payload));
    }
}

