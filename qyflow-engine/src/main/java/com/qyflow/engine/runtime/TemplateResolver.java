package com.qyflow.engine.runtime;

import java.util.*;
import java.util.regex.*;

public final class TemplateResolver {
    private static final Pattern PLACEHOLDER = Pattern.compile("\\{\\{\\s*([^{}]+?)\\s*}}");
    private final Map<String, Object> inputs;
    private final Map<String, NodeExecutionRecord> nodes;

    public TemplateResolver(RunState state) { this(state.inputs(), state.outputs()); }

    public TemplateResolver(Map<String, Object> inputs, Map<String, NodeExecutionRecord> nodes) {
        this.inputs = inputs;
        this.nodes = nodes;
    }

    public Object resolve(Object value) {
        if (value instanceof String template) {
            Matcher matcher = PLACEHOLDER.matcher(template);
            if (matcher.matches()) return lookup(matcher.group(1));
            return matcher.replaceAll(match -> Matcher.quoteReplacement(Objects.toString(lookup(match.group(1)), "")));
        }
        if (value instanceof Map<?, ?> map) {
            Map<String, Object> resolved = new LinkedHashMap<>();
            map.forEach((key, item) -> resolved.put(String.valueOf(key), resolve(item)));
            return resolved;
        }
        if (value instanceof List<?> list) return list.stream().map(this::resolve).toList();
        return value;
    }

    public String text(Object value) { return Objects.toString(resolve(value), ""); }

    private Object lookup(String path) {
        if (path.startsWith("inputs.")) return descend(inputs, path.substring(7).split("\\."), 0);
        if (path.startsWith("nodes.")) {
            String reference = path.substring(6);
            String id = nodes.keySet().stream().filter(key -> reference.startsWith(key + "."))
                    .max(Comparator.comparingInt(String::length)).orElse(null);
            if (id == null) return null;
            NodeExecutionRecord record = nodes.get(id);
            if (record == null || record.status() == NodeStatus.SKIPPED) return null;
            String[] parts = reference.substring(id.length() + 1).split("\\.", -1);
            String field = parts[0];
            if (field.equals("outputs")) return descend(record.outputs(), parts, 1);
            if (record.outputs().containsKey(field)) return descend(record.outputs(), parts, 0);
            if (parts.length == 1 && Set.of("output", "content", "textOutput").contains(field)) return record.textOutput();
        }
        return null;
    }

    private Object descend(Object value, String[] parts, int offset) {
        for (int index = offset; index < parts.length; index++) {
            if (!(value instanceof Map<?, ?> map)) return null;
            value = map.get(parts[index]);
        }
        return value;
    }
}

