package com.qyflow.engine.runtime;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("qyflow.redis")
public record ClusterRedisProperties(boolean enabled) {}
