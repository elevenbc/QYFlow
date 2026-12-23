package com.qyflow.engine.revision;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("qyflow.cache")
public record CacheProperties(@DefaultValue("true") boolean enabled,
                              @DefaultValue("true") boolean l1Enabled,
                              @DefaultValue("67108864") long l1MaxBytes,
                              @DefaultValue("60") long l1TtlSeconds,
                              @DefaultValue("false") boolean l2Enabled,
                              @DefaultValue("1800") long l2TtlSeconds,
                              @DefaultValue("0.1") double ttlJitterRatio,
                              @DefaultValue("8") int maxInflightLoads) {
    public CacheProperties {
        if (l1MaxBytes < 0 || l1TtlSeconds < 1 || l2TtlSeconds < 1 || maxInflightLoads < 1
                || !Double.isFinite(ttlJitterRatio) || ttlJitterRatio < 0 || ttlJitterRatio >= 1) {
            throw new IllegalArgumentException("Invalid DSL cache configuration");
        }
    }
}
