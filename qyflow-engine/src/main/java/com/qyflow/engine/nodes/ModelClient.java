package com.qyflow.engine.nodes;

import com.qyflow.engine.runtime.*;
import java.util.function.Consumer;

public interface ModelClient {
    record Request(String provider, String endpoint, String apiKey, String model, String systemPrompt,
                   String prompt, int ttftMs, int streamMs) {}
    record Completion(String content, TokenUsage usage) {}
    Completion complete(Request request, Cancellation cancellation, Consumer<String> token) throws Exception;
}

