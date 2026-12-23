package com.qyflow.engine.nodes;

import com.fasterxml.jackson.databind.*;
import com.qyflow.engine.graph.NodeType;
import com.qyflow.engine.runtime.*;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.*;
import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import static com.qyflow.engine.TestFixtures.*;
import static org.assertj.core.api.Assertions.*;

class NativeNodeHandlersTest {
    private final ObjectMapper mapper = new ObjectMapper();
    private HttpServer server;
    private ExecutorService serverThreads;

    @BeforeEach void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        serverThreads = Executors.newVirtualThreadPerTaskExecutor();
        server.setExecutor(serverThreads);
        server.start();
    }

    @AfterEach void stopServer() {
        server.stop(0);
        serverThreads.shutdownNow();
    }

    private String endpoint() { return "http://127.0.0.1:" + server.getAddress().getPort(); }

    @Test void realOpenAiSseCollectsDeltasAndUsage() throws Exception {
        AtomicReference<JsonNode> request = new AtomicReference<>();
        server.createContext("/v1/chat/completions", exchange -> {
            try (exchange) {
                request.set(mapper.readTree(exchange.getRequestBody()));
                exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
                exchange.sendResponseHeaders(200, 0);
                exchange.getResponseBody().write(("""
                        data: {"choices":[{"delta":{"content":"技术"}}]}

                        data: {"choices":[{"delta":{"content":"分析"}}]}

                        data: {"choices":[],"usage":{"prompt_tokens":12,"completion_tokens":4}}

                        data: [DONE]

                        """).getBytes(StandardCharsets.UTF_8));
            }
        });
        List<String> deltas = new ArrayList<>();
        var completion = new OpenAiModelClient(mapper).complete(new ModelClient.Request("openai", endpoint(), "local-test-key",
                "test-model", "system", "topic", 0, 0), new Cancellation(), deltas::add);
        assertThat(deltas).containsExactly("技术", "分析");
        assertThat(completion.content()).isEqualTo("技术分析");
        assertThat(completion.usage()).isEqualTo(new TokenUsage(12, 4));
        assertThat(request.get().path("stream").asBoolean()).isTrue();
        assertThat(request.get().path("stream_options").path("include_usage").asBoolean()).isTrue();
        assertThat(request.get().path("model").asText()).isEqualTo("test-model");
    }

    @Test void cancellingRealModelAbortsBlockedRead() throws Exception {
        CountDownLatch received = new CountDownLatch(1), release = new CountDownLatch(1);
        server.createContext("/v1/chat/completions", exchange -> {
            try (exchange) {
                exchange.sendResponseHeaders(200, 0);
                exchange.getResponseBody().write("data: {\"choices\":[{\"delta\":{\"content\":\"first\"}}]}\n\n".getBytes(StandardCharsets.UTF_8));
                exchange.getResponseBody().flush();
                try { release.await(5, TimeUnit.SECONDS); } catch (InterruptedException ex) { Thread.currentThread().interrupt(); }
            }
        });
        Cancellation cancellation = new Cancellation();
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            Future<ModelClient.Completion> future = executor.submit(() -> new OpenAiModelClient(mapper).complete(
                    new ModelClient.Request("openai", endpoint(), "local-key", "model", "", "prompt", 0, 0),
                    cancellation, text -> received.countDown()));
            try {
                assertThat(received.await(2, TimeUnit.SECONDS)).isTrue();
                cancellation.cancel();
                assertThatThrownBy(() -> future.get(2, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class);
            } finally { release.countDown(); cancellation.cancel(); }
        }
    }

    @Test void mockCompletionIsDeterministicAndEmitsAllText() throws Exception {
        ModelClient.Request request = new ModelClient.Request("mock", "mock://local", "", "demo", "", "投研主题", 0, 0);
        OpenAiModelClient client = new OpenAiModelClient(mapper);
        StringBuilder streamed = new StringBuilder();
        var first = client.complete(request, new Cancellation(), streamed::append);
        var second = client.complete(request, new Cancellation(), delta -> {});
        assertThat(first).isEqualTo(second);
        assertThat(streamed.toString()).isEqualTo(first.content());
        assertThat(first.usage().completionTokens()).isPositive();
    }

    @Test void httpPostResolvesUrlHeadersAndStructuredBodyAndBlocksLoopbackByDefault() throws Exception {
        AtomicReference<JsonNode> body = new AtomicReference<>();
        AtomicReference<String> header = new AtomicReference<>();
        server.createContext("/tool", exchange -> {
            try (exchange) {
                header.set(exchange.getRequestHeaders().getFirst("X-Topic"));
                body.set(mapper.readTree(exchange.getRequestBody()));
                byte[] answer = "{\"value\":7}".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, answer.length);
                exchange.getResponseBody().write(answer);
            }
        });
        var node = node("http", NodeType.HTTP_TOOL, Map.of("url", "{{inputs.url}}", "method", "POST",
                "headers", Map.of("X-Topic", "{{inputs.topic}}"), "body", Map.of("topic", "{{inputs.topic}}")));
        NodeContext context = new NodeContext(state(Map.of("url", endpoint() + "/tool", "topic", "AI")), 1,
                new Cancellation(), (id, token) -> {});
        NodeResult result = new HttpToolNodeHandler(mapper, properties()).execute(node, context);
        assertThat(result.status()).isEqualTo(NodeStatus.SUCCEEDED);
        assertThat(result.outputs().get("output")).isEqualTo(Map.of("value", 7));
        assertThat(header.get()).isEqualTo("AI");
        assertThat(body.get().path("topic").asText()).isEqualTo("AI");
        EngineProperties blocked = new EngineProperties(false, 8, 2, 2, 8, 16, 8, 16, 2, 8, 512, 4194304, 4000,
                "mock://local", "", "demo");
        assertThatThrownBy(() -> new HttpToolNodeHandler(mapper, blocked).execute(node, context))
                .isInstanceOf(UnknownHostException.class);
    }

    @Test void mockHttpToolReturnsOfflineResultAndRealRedirectIsNotFollowed() throws Exception {
        server.createContext("/redirect", exchange -> {
            try (exchange) {
                exchange.getResponseHeaders().set("Location", endpoint() + "/secret");
                exchange.sendResponseHeaders(302, -1);
            }
        });
        HttpToolNodeHandler handler = new HttpToolNodeHandler(mapper, properties());
        NodeContext ctx = new NodeContext(state(Map.of()), 1, new Cancellation(), (id, token) -> {});
        assertThat(handler.execute(node("mock", NodeType.HTTP_TOOL, Map.of("url", "mock-tool://research")), ctx).status())
                .isEqualTo(NodeStatus.SUCCEEDED);
        assertThat(handler.execute(node("real", NodeType.HTTP_TOOL, Map.of("url", endpoint() + "/redirect")), ctx).status())
                .isEqualTo(NodeStatus.FAILED);
    }
}

