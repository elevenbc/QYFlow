package com.qyflow.engine.runtime;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("qyflow.engine")
public record EngineProperties(boolean allowLoopbackTools, int maxConcurrency, int runThreads, int runQueue,
                               int nodeThreads, int nodeQueue, int timedThreads, int timedQueue,
                               int writerThreads, int writerQueue, int maxFrames, long maxBytes,
                               int defaultTimeoutMs, String modelEndpoint, String modelApiKey, String modelName) {}

