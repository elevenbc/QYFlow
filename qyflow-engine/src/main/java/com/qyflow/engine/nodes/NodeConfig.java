package com.qyflow.engine.nodes;

import java.util.*;

final class NodeConfig {
    private NodeConfig() {}
    static String text(Map<String, Object> config, String key, String fallback) {
        return Objects.toString(config.get(key), fallback);
    }
    static int integer(Map<String, Object> config, String key, int fallback) {
        Object value = config.get(key);
        return value == null ? fallback : Integer.parseInt(value.toString());
    }
    static boolean bool(Map<String, Object> config, String key, boolean fallback) {
        Object value = config.get(key);
        return value == null ? fallback : Boolean.parseBoolean(value.toString());
    }
    @SuppressWarnings("unchecked")
    static Map<String, Object> map(Object value) {
        return value instanceof Map<?, ?> map ? (Map<String, Object>) map : Map.of();
    }
}

