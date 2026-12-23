package com.qyflow.engine.nodes;

import com.fasterxml.jackson.databind.*;
import com.qyflow.engine.runtime.*;
import okhttp3.*;
import org.springframework.stereotype.Component;
import java.io.IOException;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

@Component
public class OpenAiModelClient implements ModelClient {
    private final ObjectMapper mapper;
    private final OkHttpClient client = new OkHttpClient.Builder().connectTimeout(15, TimeUnit.SECONDS)
            .readTimeout(0, TimeUnit.MILLISECONDS).followRedirects(false).followSslRedirects(false).build();

    public OpenAiModelClient(ObjectMapper mapper) { this.mapper = mapper; }

    @Override public Completion complete(Request request, Cancellation cancellation, Consumer<String> token) throws Exception {
        if ("mock".equalsIgnoreCase(request.provider()) || request.endpoint() == null
                || request.endpoint().startsWith("mock://") || request.apiKey() == null || request.apiKey().isBlank()) {
            return mock(request, cancellation, token);
        }
        String endpoint = request.endpoint().replaceAll("/+$", "");
        if (!endpoint.endsWith("/chat/completions")) {
            endpoint += endpoint.endsWith("/v1") ? "/chat/completions" : "/v1/chat/completions";
        }
        Map<String, Object> body = Map.of("model", request.model(), "stream", true,
                "stream_options", Map.of("include_usage", true), "messages", List.of(
                        Map.of("role", "system", "content", Objects.toString(request.systemPrompt(), "")),
                        Map.of("role", "user", "content", request.prompt())));
        okhttp3.Request httpRequest = new okhttp3.Request.Builder().url(endpoint)
                .header("Authorization", "Bearer " + request.apiKey()).header("Accept", "text/event-stream")
                .post(RequestBody.create(mapper.writeValueAsString(body), MediaType.get("application/json"))).build();
        Call call = client.newCall(httpRequest);
        StringBuilder content = new StringBuilder();
        TokenUsage usage = TokenUsage.ZERO;
        try (AutoCloseable hook = cancellation.onCancel(call::cancel); Response response = call.execute()) {
            if (!response.isSuccessful() || response.body() == null) throw new IOException("Model HTTP " + response.code());
            var source = response.body().source();
            String line;
            StringBuilder data = new StringBuilder();
            while ((line = source.readUtf8Line()) != null) {
                cancellation.check();
                if (line.startsWith("data:")) {
                    if (!data.isEmpty()) data.append('\n');
                    data.append(line.substring(5).stripLeading());
                } else if (line.isEmpty() && !data.isEmpty()) {
                    String event = data.toString();
                    data.setLength(0);
                    if (event.equals("[DONE]")) break;
                    usage = consume(event, content, usage, token);
                }
            }
            if (!data.isEmpty() && !data.toString().equals("[DONE]")) usage = consume(data.toString(), content, usage, token);
        }
        cancellation.check();
        return new Completion(content.toString(), usage);
    }

    private TokenUsage consume(String event, StringBuilder content, TokenUsage usage, Consumer<String> token) throws IOException {
        JsonNode json = mapper.readTree(event);
        if (json.hasNonNull("error")) throw new IOException("Model returned a streaming error");
        String delta = json.path("choices").path(0).path("delta").path("content").asText("");
        if (!delta.isEmpty()) {
            content.append(delta);
            token.accept(delta);
        }
        JsonNode count = json.path("usage");
        return count.isObject() ? new TokenUsage(count.path("prompt_tokens").asLong(), count.path("completion_tokens").asLong()) : usage;
    }

    private Completion mock(Request request, Cancellation cancellation, Consumer<String> token) throws InterruptedException {
        String prompt = request.prompt();
        boolean chinese = (request.systemPrompt() + prompt).codePoints().anyMatch(cp -> Character.UnicodeScript.of(cp) == Character.UnicodeScript.HAN);
        String result = chinese
                ? "分析结论：围绕" + prompt + "，技术趋势持续演进，市场需求值得关注。风险包括数据偏差与波动，建议交叉验证并分阶段决策。"
                : "Analysis of " + prompt + ": technical progress and market demand show potential. Key risks include uncertainty and volatility. Validate evidence and proceed in stages.";
        int[] points = result.codePoints().toArray();
        int chunks = Math.min(16, points.length);
        pause(Math.max(0, request.ttftMs()), cancellation);
        long started = System.nanoTime();
        for (int i = 0; i < chunks; i++) {
            cancellation.check();
            int from = i * points.length / chunks;
            int to = (i + 1) * points.length / chunks;
            token.accept(new String(points, from, to - from));
            if (i + 1 < chunks) {
                long due = (long) Math.max(0, request.streamMs()) * (i + 1) / Math.max(1, chunks - 1);
                pause(Math.max(0, due - TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started)), cancellation);
            }
        }
        return new Completion(result, new TokenUsage(Math.max(1, (prompt.codePointCount(0, prompt.length()) + 3) / 4),
                Math.max(1, (points.length + 3) / 4)));
    }

    private static void pause(long millis, Cancellation cancellation) throws InterruptedException {
        long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
        while (System.nanoTime() < end) {
            cancellation.check();
            Thread.sleep(Math.min(50, Math.max(1, TimeUnit.NANOSECONDS.toMillis(end - System.nanoTime()))));
        }
        cancellation.check();
    }
}

