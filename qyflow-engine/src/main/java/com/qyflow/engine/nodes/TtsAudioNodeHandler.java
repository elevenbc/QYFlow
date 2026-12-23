package com.qyflow.engine.nodes;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.qyflow.engine.audio.*;
import com.qyflow.engine.graph.*;
import com.qyflow.engine.runtime.*;
import okhttp3.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import javax.sound.sampled.AudioSystem;
import java.io.*;
import java.util.*;
import java.util.concurrent.TimeUnit;

@Component
public class TtsAudioNodeHandler implements NodeHandler {
    private static final String DASHSCOPE = "https://dashscope.aliyuncs.com/api/v1/services/aigc/multimodal-generation/generation";
    private final AudioAssetStore assets;
    private final ObjectMapper mapper;
    private final String defaultKey;
    private final OkHttpClient client = new OkHttpClient.Builder().build();

    public TtsAudioNodeHandler(AudioAssetStore assets, ObjectMapper mapper, @Value("${TTS_API_KEY:}") String defaultKey) {
        this.assets = assets;
        this.mapper = mapper;
        this.defaultKey = defaultKey;
    }

    @Override public NodeType supportedType() { return NodeType.TTS_AUDIO; }

    @Override public NodeResult execute(NodeSpec node, NodeContext ctx) throws Exception {
        Map<String, Object> config = node.config();
        String text = ctx.templates().text(config.get("text")).strip();
        if (text.isBlank()) return NodeResult.failed("TTS text is required");
        String key = NodeConfig.text(config, "apiKey", defaultKey).strip();
        if ("${TTS_API_KEY}".equals(key)) key = defaultKey;
        String provider = NodeConfig.text(config, "provider", key.isBlank() ? "mock" : "dashscope").toLowerCase(Locale.ROOT);
        if (!Set.of("mock", "dashscope", "openai").contains(provider)) return NodeResult.failed("Unsupported TTS provider");
        if (key.isBlank()) provider = "mock";
        String voice = NodeConfig.text(config, "voice", "openai".equals(provider) ? "alloy" : "Cherry");
        double speed = Double.parseDouble(NodeConfig.text(config, "speed", "1.0"));
        if (!Double.isFinite(speed) || speed < 0.5 || speed > 2.0) return NodeResult.failed("TTS speed must be between 0.5 and 2.0");
        String format = NodeConfig.text(config, "format", "openai".equals(provider) ? "mp3" : "wav").toLowerCase(Locale.ROOT);
        if (!Set.of("wav", "mp3").contains(format)) return NodeResult.failed("TTS format must be wav or mp3");
        ctx.checkCancelled();
        byte[] bytes;
        if ("mock".equals(provider)) {
            bytes = PodcastChime.generate(text, speed);
        } else {
            int timeout = NodeConfig.integer(config, "timeoutMs", node.timeoutMs() == null ? 30000 : node.timeoutMs());
            OkHttpClient timed = client.newBuilder().callTimeout(timeout, TimeUnit.MILLISECONDS).build();
            if ("openai".equals(provider)) {
                String endpoint = NodeConfig.text(config, "endpoint", "https://api.openai.com").replaceAll("/+$", "");
                if (!endpoint.endsWith("/audio/speech")) endpoint += endpoint.endsWith("/v1") ? "/audio/speech" : "/v1/audio/speech";
                bytes = fetch(timed, post(endpoint, key, Map.of("model", NodeConfig.text(config, "model", "tts-1"),
                        "input", text, "voice", voice, "speed", speed, "response_format", format)), ctx);
            } else {
                String endpoint = NodeConfig.text(config, "endpoint", DASHSCOPE);
                byte[] response = fetch(timed, post(endpoint, key, Map.of("model", NodeConfig.text(config, "model", "qwen3-tts-flash"),
                        "input", Map.of("text", text, "voice", voice, "language_type", "Auto"),
                        "parameters", Map.of("format", format, "speech_rate", speed))), ctx);
                if (audioFormat(response) != null) bytes = response;
                else {
                    JsonNode audio = mapper.readTree(response).path("output").path("audio");
                    String url = audio.path("url").asText();
                    if (!url.isBlank()) {
                        bytes = fetch(timed, new Request.Builder().url(url).get().build(), ctx);
                    } else if (!audio.path("data").asText().isBlank()) {
                        bytes = Base64.getDecoder().decode(audio.path("data").asText());
                    } else return NodeResult.failed("DashScope response contains no audio");
                }
            }
        }
        ctx.checkCancelled();
        // Report the actual returned encoding; the native Qwen endpoint may return WAV.
        format = audioFormat(bytes);
        if (format == null) return NodeResult.failed("TTS response is not WAV or MP3 audio");
        long duration = duration(bytes, format);
        var asset = assets.put(bytes, format, duration);
        String url = "/api/v1/audio/" + asset.audioId();
        Map<String, Object> outputs = new LinkedHashMap<>(Map.of("audioId", asset.audioId(), "audioUrl", url,
                "format", format, "provider", provider, "voice", voice, "speed", speed, "bytes", asset.size(),
                "durationMs", duration, "textPreview", text.substring(0, text.offsetByCodePoints(0, Math.min(120, text.codePointCount(0, text.length())))),
                "output", url));
        return NodeResult.success(outputs, url);
    }

    private Request post(String endpoint, String key, Map<String, Object> body) throws IOException {
        return new Request.Builder().url(endpoint).header("Authorization", "Bearer " + key)
                .post(RequestBody.create(mapper.writeValueAsString(body), MediaType.get("application/json"))).build();
    }

    private byte[] fetch(OkHttpClient timed, Request request, NodeContext ctx) throws Exception {
        Call call = timed.newCall(request);
        try (AutoCloseable hook = ctx.cancellation().onCancel(call::cancel); Response response = call.execute()) {
            if (!response.isSuccessful() || response.body() == null) throw new IOException("TTS HTTP " + response.code());
            byte[] bytes = response.body().byteStream().readNBytes(AudioAssetStore.MAX_BYTES + 1);
            if (bytes.length > AudioAssetStore.MAX_BYTES) throw new IOException("TTS response exceeds audio cache capacity");
            return bytes;
        }
    }

    private static String audioFormat(byte[] bytes) {
        if (bytes.length >= 44 && bytes[0] == 'R' && bytes[1] == 'I' && bytes[2] == 'F' && bytes[3] == 'F'
                && bytes[8] == 'W' && bytes[9] == 'A' && bytes[10] == 'V' && bytes[11] == 'E') return "wav";
        if (bytes.length >= 3 && (bytes[0] == 'I' && bytes[1] == 'D' && bytes[2] == '3'
                || (bytes[0] & 255) == 255 && (bytes[1] & 224) == 224)) return "mp3";
        return null;
    }

    private static long duration(byte[] bytes, String format) {
        if ("wav".equals(format)) {
            try (var stream = AudioSystem.getAudioInputStream(new ByteArrayInputStream(bytes))) {
                return Math.round(1000.0 * stream.getFrameLength() / stream.getFormat().getFrameRate());
            } catch (Exception ex) { throw new IllegalArgumentException("Invalid WAV audio", ex); }
        }
        return Math.max(1, Math.round(bytes.length / 16.0)); // Estimate for 128 kbps MP3.
    }
}
