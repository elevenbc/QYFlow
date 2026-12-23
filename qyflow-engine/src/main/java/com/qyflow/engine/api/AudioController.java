package com.qyflow.engine.api;

import com.qyflow.engine.audio.AudioAssetStore;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.core.io.Resource;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;
import java.time.Duration;
import java.util.NoSuchElementException;

@RestController
@RequestMapping("/api/v1/audio")
public class AudioController {
    private final AudioAssetStore assets;
    public AudioController(AudioAssetStore assets) { this.assets = assets; }

    @GetMapping("/{audioId}")
    public ResponseEntity<Resource> audio(@PathVariable String audioId,
                                          @RequestParam(defaultValue = "false") boolean download) {
        var asset = assets.get(audioId).orElseThrow(() -> new NoSuchElementException("Audio asset not found: " + audioId));
        var response = ResponseEntity.ok().contentType(MediaType.parseMediaType(asset.contentType()))
                .contentLength(asset.size()).header(HttpHeaders.ACCEPT_RANGES, "bytes")
                .cacheControl(CacheControl.maxAge(Duration.ofHours(24)).cachePrivate());
        if (download) response.header(HttpHeaders.CONTENT_DISPOSITION,
                ContentDisposition.attachment().filename(asset.filename()).build().toString());
        // Spring's resource converter handles Range requests, including 206 and 416 responses.
        return response.body(new ByteArrayResource(asset.bytes()));
    }
}
