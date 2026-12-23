package com.qyflow.engine.api;

import java.util.Map;

public record ResumeRequest(String checkpointId, Map<String, Object> patchInputs, Integer maxConcurrency, Boolean forkNewRun) {}
