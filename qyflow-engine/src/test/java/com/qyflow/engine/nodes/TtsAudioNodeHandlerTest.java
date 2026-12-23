package com.qyflow.engine.nodes;

import com.fasterxml.jackson.databind.*;
import com.qyflow.engine.audio.*;
import com.qyflow.engine.graph.NodeType;
import com.qyflow.engine.runtime.*;
import com.qyflow.engine.storage.DemoWorkflows;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.ActiveProfiles;
import javax.sound.sampled.AudioSystem;
import java.io.*;
import java.net.*;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import static com.qyflow.engine.TestFixtures.*;
import static org.assertj.core.api.Assertions.*;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "spring.datasource.url=jdbc:h2:mem:tts-test;MODE=MySQL;DB_CLOSE_DELAY=-1;DATABASE_TO_LOWER=TRUE",
        "qyflow.engine.model-endpoint=mock://local"})
@ActiveProfiles("h2")
class TtsAudioNodeHandlerTest {
    @LocalServerPort int port;
    @Autowired AudioAssetStore assets;
    @Autowired ObjectMapper mapper;
    private final HttpClient http = HttpClient.newHttpClient();

    @Test void offlineModeProducesValidPcmWavAndSupportsDownloadAndRanges() throws Exception {
        NodeResult result = execute(Map.of("provider", "mock", "text", "{{inputs.topic}}", "voice", "Cherry"));
        assertThat(result.status()).isEqualTo(NodeStatus.SUCCEEDED);
        assertThat(result.outputs()).containsEntry("provider", "mock").containsEntry("format", "wav")
                .containsEntry("voice", "Cherry").containsEntry("speed", 1.0);
        var asset = assets.get(result.outputs().get("audioId").toString()).orElseThrow();
        assertWav(asset.bytes());
        assertThat(asset.durationMs()).isBetween(2000L, 4000L);
        assertThat(asset.size()).isBetween(88000, 180000);
        String url = result.outputs().get("audioUrl").toString();
        var response = get(url);
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.headers().firstValue("Content-Type")).contains("audio/wav");
        assertThat(response.headers().firstValue("Accept-Ranges")).contains("bytes");
        assertThat(response.headers().firstValue("Cache-Control")).isPresent();
        assertThat(response.body()).isEqualTo(asset.bytes());
        var download = get(url + "?download=true");
        assertThat(download.headers().firstValue("Content-Disposition").orElseThrow()).contains("attachment", ".wav");
        var range = http.send(HttpRequest.newBuilder(uri(url)).header("Range", "bytes=0-43").GET().build(), HttpResponse.BodyHandlers.ofByteArray());
        assertThat(range.statusCode()).isEqualTo(206);
        assertThat(range.body()).isEqualTo(Arrays.copyOf(asset.bytes(), 44));
    }

    @Test void defaultsToOfflineWithEmptyKeyAndValidatesTextAndSpeed() throws Exception {
        NodeResult fallback = execute(Map.of("provider", "openai", "apiKey", "", "text", "offline", "format", "mp3"));
        assertThat(fallback.outputs()).containsEntry("provider", "mock").containsEntry("format", "wav");
        assertThat(execute(Map.of("text", "   ")).status()).isEqualTo(NodeStatus.FAILED);
        assertThat(execute(Map.of("text", "test", "speed", 2.5)).status()).isEqualTo(NodeStatus.FAILED);
    }

    @Test void openAiCompatibleSpeechUsesConfiguredEndpointAndReturnsAudio() throws Exception {
        byte[] wav = PodcastChime.generate("cloud sample", 1.0);
        AtomicReference<JsonNode> body = new AtomicReference<>();
        AtomicReference<String> auth = new AtomicReference<>();
        HttpServer server = localServer();
        server.createContext("/v1/audio/speech", exchange -> {
            try (exchange) {
                body.set(mapper.readTree(exchange.getRequestBody()));
                auth.set(exchange.getRequestHeaders().getFirst("Authorization"));
                respond(exchange, "audio/wav", wav);
            }
        });
        server.start();
        try {
            NodeResult result = execute(Map.of("text", "{{inputs.topic}}", "provider", "openai",
                    "endpoint", address(server) + "/v1", "apiKey", "local-key", "format", "wav", "voice", "nova", "speed", 1.2));
            assertThat(result.status()).isEqualTo(NodeStatus.SUCCEEDED);
            assertThat(auth.get()).isEqualTo("Bearer local-key");
            assertThat(body.get().path("input").asText()).isEqualTo("podcast topic");
            assertThat(body.get().path("voice").asText()).isEqualTo("nova");
            assertThat(body.get().path("speed").asDouble()).isEqualTo(1.2);
            assertThat(body.get().path("response_format").asText()).isEqualTo("wav");
            assertThat(result.outputs()).containsEntry("provider", "openai");
            assertThat(get(result.outputs().get("audioUrl").toString()).body()).isEqualTo(wav);
        } finally { server.stop(0); }
    }

    @Test void dashScopeSpeechDownloadsAudioUrlAndPreservesEncoding() throws Exception {
        byte[] wav = PodcastChime.generate("cloud sample", 1.0);
        AtomicReference<JsonNode> body = new AtomicReference<>();
        AtomicReference<String> auth = new AtomicReference<>();
        AtomicReference<String> downloadAuth = new AtomicReference<>();
        HttpServer server = localServer();
        server.createContext("/generation", exchange -> {
            try (exchange) {
                body.set(mapper.readTree(exchange.getRequestBody()));
                auth.set(exchange.getRequestHeaders().getFirst("Authorization"));
                respond(exchange, "application/json", mapper.writeValueAsBytes(Map.of("output",
                        Map.of("audio", Map.of("url", address(server) + "/result.wav")))));
            }
        });
        server.createContext("/result.wav", exchange -> {
            try (exchange) {
                downloadAuth.set(exchange.getRequestHeaders().getFirst("Authorization"));
                respond(exchange, "audio/wav", wav);
            }
        });
        server.start();
        try {
            NodeResult result = execute(Map.of("text", "{{inputs.topic}}", "provider", "dashscope",
                    "endpoint", address(server) + "/generation", "apiKey", "local-dashscope", "voice", "Ethan",
                    "speed", 0.9, "format", "wav"));
            assertThat(result.status()).isEqualTo(NodeStatus.SUCCEEDED);
            assertThat(auth.get()).isEqualTo("Bearer local-dashscope");
            assertThat(downloadAuth.get()).isNull();
            assertThat(body.get().path("model").asText()).isEqualTo("qwen3-tts-flash");
            assertThat(body.get().path("input").path("text").asText()).isEqualTo("podcast topic");
            assertThat(body.get().path("input").path("voice").asText()).isEqualTo("Ethan");
            assertThat(result.outputs()).containsEntry("provider", "dashscope").containsEntry("format", "wav");
            assertThat(get(result.outputs().get("audioUrl").toString()).body()).isEqualTo(wav);
        } finally { server.stop(0); }
    }

    @Test void cancellationActivelyStopsCloudSpeechRequest() throws Exception {
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        HttpServer server = localServer();
        server.createContext("/v1/audio/speech", exchange -> {
            try (exchange) {
                entered.countDown();
                try { release.await(5, TimeUnit.SECONDS); }
                catch (InterruptedException ex) { Thread.currentThread().interrupt(); }
            }
        });
        server.start();
        Cancellation cancellation = new Cancellation();
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            Future<NodeResult> pending = executor.submit(() -> new TtsAudioNodeHandler(assets, mapper, "").execute(
                    node("tts", NodeType.TTS_AUDIO, Map.of("text", "cloud", "provider", "openai",
                            "endpoint", address(server), "apiKey", "local-key")),
                    new NodeContext(state(Map.of()), 1, cancellation, (id, token) -> {})));
            assertThat(entered.await(3, TimeUnit.SECONDS)).isTrue();
            cancellation.cancel();
            assertThatThrownBy(() -> pending.get(2, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(IOException.class);
        } finally {
            release.countDown();
            server.stop(0);
        }
    }

    @Test void podcastDemoStreamsSevenNodesAndReusesAudioOnResume() throws Exception {
        assertThat(DemoWorkflows.aiPodcast().nodes()).hasSize(7);
        var response = post("/api/v1/runs/stream", Map.of("workflowId", "demo-ai-podcast-studio",
                "inputs", DemoWorkflows.aiPodcast().metadata().get("sampleInput")));
        assertThat(response.statusCode()).isEqualTo(200);
        List<JsonNode> events = events(response.body());
        JsonNode summary = events.getLast().path("payload").path("summary");
        assertThat(events.getLast().path("type").asText()).isEqualTo("run_end");
        assertThat(summary.path("status").asText()).isEqualTo("SUCCEEDED");
        assertThat(summary.path("timeline").size()).isEqualTo(7);
        String url = summary.findValuesAsText("audioUrl").getFirst();
        assertThat(url).startsWith("/api/v1/audio/");
        assertThat(summary.path("outputText").asText()).contains(url, "主持人", "嘉宾", "技术的价值");
        assertWav(get(url).body());
        String runId = response.headers().firstValue("X-Run-Id").orElseThrow();
        var resumed = post("/api/v1/runs/" + runId + "/resume", Map.of());
        List<JsonNode> replay = events(resumed.body());
        assertThat(replay.stream().filter(event -> event.path("type").asText().equals("node_replayed")).count()).isEqualTo(7);
        assertThat(replay.getLast().path("payload").path("summary").findValuesAsText("audioUrl")).containsExactly(url);
    }

    @Test void podcastPromptProducesTtsWorkflow() throws Exception {
        var response = post("/api/v1/orchestrator/draft", Map.of("requirement",
                "构建一个 AI 播客创作工作流：先并行提炼资料与金句，再改写口播稿并用超拟人语音合成输出音频"));
        JsonNode draft = mapper.readTree(response.body());
        assertThat(draft.path("validationStatus").path("valid").asBoolean()).isTrue();
        assertThat(draft.path("spec").findValuesAsText("type")).contains("TTS_AUDIO");
    }

    private NodeResult execute(Map<String, Object> config) throws Exception {
        return new TtsAudioNodeHandler(assets, mapper, "").execute(node("tts", NodeType.TTS_AUDIO, config),
                new NodeContext(state(Map.of("topic", "podcast topic")), 1, new Cancellation(), (id, token) -> {}));
    }
    private void assertWav(byte[] bytes) throws Exception {
        assertThat(new String(bytes, 0, 4, StandardCharsets.US_ASCII)).isEqualTo("RIFF");
        assertThat(new String(bytes, 8, 4, StandardCharsets.US_ASCII)).isEqualTo("WAVE");
        try (var stream = AudioSystem.getAudioInputStream(new ByteArrayInputStream(bytes))) {
            assertThat(stream.getFormat().getSampleRate()).isEqualTo(22050);
            assertThat(stream.getFormat().getChannels()).isEqualTo(1);
            assertThat(stream.getFormat().getSampleSizeInBits()).isEqualTo(16);
            assertThat(stream.getFrameLength()).isPositive();
        }
    }
    private HttpServer localServer() throws IOException { return HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0); }
    private String address(HttpServer server) { return "http://127.0.0.1:" + server.getAddress().getPort(); }
    private void respond(HttpExchange exchange, String type, byte[] bytes) throws IOException {
        exchange.getResponseHeaders().set("Content-Type", type);
        exchange.sendResponseHeaders(200, bytes.length);
        exchange.getResponseBody().write(bytes);
    }
    private URI uri(String path) { return URI.create("http://localhost:" + port + path); }
    private HttpResponse<byte[]> get(String path) throws Exception {
        return http.send(HttpRequest.newBuilder(uri(path)).GET().build(), HttpResponse.BodyHandlers.ofByteArray());
    }
    private HttpResponse<String> post(String path, Object body) throws Exception {
        return http.send(HttpRequest.newBuilder(uri(path)).timeout(Duration.ofSeconds(30)).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(body))).build(), HttpResponse.BodyHandlers.ofString());
    }
    private List<JsonNode> events(String body) throws Exception {
        List<JsonNode> events = new ArrayList<>();
        for (String line : body.split("\\R")) if (line.startsWith("data:")) events.add(mapper.readTree(line.substring(5)));
        return events;
    }
}
