package com.qyflow.engine.admission;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.util.Map;

@ConfigurationProperties("qyflow.admission")
public record AdmissionProperties(Mode mode,
                                  @DefaultValue("8") int defaultPoolLimit,
                                  @DefaultValue("4") int defaultTenantLimit,
                                  @DefaultValue("15000") long leaseTtlMs,
                                  @DefaultValue("0") long waitTimeoutMs,
                                  @DefaultValue("50") long waitPollMs,
                                  @DefaultValue("true") boolean failClosed,
                                  Map<String, Integer> poolLimits) {
    public enum Mode { LOCAL, REDIS }

    public AdmissionProperties {
        if (leaseTtlMs < 1 || waitPollMs < 1) throw new IllegalArgumentException("Lease TTL and wait poll must be positive");
        poolLimits = poolLimits == null ? Map.of() : Map.copyOf(poolLimits);
    }
}
