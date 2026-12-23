package com.qyflow.engine.graph;
public record EdgeSpec(String id, String source, String target, EdgeKind kind, String conditionLabel) {
    public EdgeSpec {
        kind = kind == null ? EdgeKind.NORMAL : kind;
    }
}

