package com.qyflow.engine.graph;
public record RetryPolicy(int maxRetries, long backoffMs, boolean fallbackOnError) {
    public RetryPolicy {
        if (maxRetries < 0 || backoffMs < 0) throw new IllegalArgumentException("Invalid retry policy");
    }
    public static final RetryPolicy NONE = new RetryPolicy(0, 0, false);
}

