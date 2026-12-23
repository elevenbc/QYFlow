package com.qyflow.engine.audio;

import org.springframework.stereotype.Component;
import java.util.*;

@Component
public class AudioAssetStore {
    public static final int MAX_BYTES = 64 * 1024 * 1024;
    private static final int MAX_ASSETS = 64;
    public record Asset(String audioId, byte[] bytes, String contentType, String filename, long durationMs) {
        public int size() { return bytes.length; }
    }

    private final Map<String, Asset> assets = new LinkedHashMap<>(16, 0.75f, true);
    private long totalBytes;

    public synchronized Asset put(byte[] bytes, String format, long durationMs) {
        if (bytes.length == 0 || bytes.length > MAX_BYTES) throw new IllegalArgumentException("Invalid audio size");
        String id = UUID.randomUUID().toString();
        String contentType = "wav".equals(format) ? "audio/wav" : "audio/mpeg";
        Asset asset = new Asset(id, bytes.clone(), contentType, "qyflow-" + id + "." + format, durationMs);
        assets.put(id, asset);
        totalBytes += asset.size();
        while (assets.size() > MAX_ASSETS || totalBytes > MAX_BYTES) {
            var oldest = assets.entrySet().iterator();
            totalBytes -= oldest.next().getValue().size();
            oldest.remove();
        }
        return asset;
    }

    public synchronized Optional<Asset> get(String id) { return Optional.ofNullable(assets.get(id)); }
}
