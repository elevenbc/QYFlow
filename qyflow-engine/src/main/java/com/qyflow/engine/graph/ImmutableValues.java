package com.qyflow.engine.graph;

import java.util.*;
import java.math.BigDecimal;
import java.math.BigInteger;

/** Copies JSON-compatible values recursively, preserving insertion order and null values. */
public final class ImmutableValues {
    private ImmutableValues() {}

    public static Map<String, Object> map(Map<String, ?> source) {
        if (source == null) return Map.of();
        Map<String, Object> copy = new LinkedHashMap<>();
        source.forEach((key, value) -> copy.put(Objects.requireNonNull(key), freeze(value)));
        return Collections.unmodifiableMap(copy);
    }

    public static Object freeze(Object value) {
        if (value instanceof Map<?, ?> nested) {
            Map<String, Object> copy = new LinkedHashMap<>();
            nested.forEach((key, item) -> copy.put((String) key, freeze(item)));
            return Collections.unmodifiableMap(copy);
        }
        if (value instanceof List<?> list) {
            return list.stream().map(ImmutableValues::freeze).toList();
        }
        if (value instanceof Double number && !Double.isFinite(number)
                || value instanceof Float decimal && !Float.isFinite(decimal)) {
            throw new IllegalArgumentException("JSON numbers must be finite");
        }
        if (value == null || value instanceof String || value instanceof Boolean
                || value instanceof Byte || value instanceof Short || value instanceof Integer || value instanceof Long
                || value instanceof Double || value instanceof Float || value instanceof BigDecimal || value instanceof BigInteger) {
            return value;
        }
        if (value instanceof Number number) return new BigDecimal(number.toString());
        throw new IllegalArgumentException("Expected JSON-compatible value: " + value.getClass().getSimpleName());
    }
}

