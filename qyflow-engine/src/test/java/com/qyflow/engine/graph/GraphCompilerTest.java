package com.qyflow.engine.graph;

import org.junit.jupiter.api.Test;
import java.util.*;
import static com.qyflow.engine.TestFixtures.*;
import static org.assertj.core.api.Assertions.*;

class GraphCompilerTest {
    private final GraphCompiler compiler = new GraphCompiler();

    @Test void validDagAndImmutableNestedConfig() {
        List<Object> contents = new ArrayList<>(List.of("original"));
        Map<String, Object> config = new LinkedHashMap<>(Map.of("items", contents));
        NodeSpec start = node("s", NodeType.START, config);
        contents.add("mutated");
        config.put("extra", true);
        CompiledPlan plan = compiler.compile(spec(List.of(start, node("e", NodeType.END)), edge("s", "e")));
        assertThat(plan.topologyOrder()).containsExactly("s", "e");
        assertThat(plan.fan().get("s")).isEqualTo(new CompiledPlan.Fan(0, 1));
        assertThat(start.config()).containsOnlyKeys("items");
        assertThat(start.config().get("items")).isEqualTo(List.of("original"));
        assertThatThrownBy(() -> plan.outgoing().get("s").clear()).isInstanceOf(UnsupportedOperationException.class);
    }

    @Test void diamondHasTwoIncomingEdgesAtJoin() {
        CompiledPlan plan = compiler.compile(spec(List.of(node("s", NodeType.START), node("a", NodeType.LLM),
                node("b", NodeType.LLM), node("j", NodeType.LLM), node("e", NodeType.END)),
                edge("s", "a"), edge("s", "b"), edge("a", "j"), edge("b", "j"), edge("j", "e")));
        assertThat(plan.topologyOrder()).containsExactly("s", "a", "b", "j", "e");
        assertThat(plan.fan().get("j")).isEqualTo(new CompiledPlan.Fan(2, 1));
        assertThat(plan.incoming().get("j")).extracting(EdgeSpec::source).containsExactly("a", "b");
    }

    @Test void rejectsCycle() {
        assertThatThrownBy(() -> compiler.compile(spec(List.of(node("s", NodeType.START), node("a", NodeType.LLM),
                node("b", NodeType.LLM), node("e", NodeType.END)), edge("s", "a"), edge("a", "b"),
                edge("b", "a"), edge("b", "e")))).hasMessageContaining("cycle");
    }

    @Test void rejectsMissingStartAndEnd() {
        assertThatThrownBy(() -> compiler.compile(spec(List.of(node("x", NodeType.LLM)))))
                .hasMessageContaining("START").hasMessageContaining("END");
    }

    @Test void rejectsUnreachableNodes() {
        assertThatThrownBy(() -> compiler.compile(spec(List.of(node("s", NodeType.START), node("e", NodeType.END),
                node("orphan", NodeType.LLM)), edge("s", "e")))).hasMessageContaining("Unreachable node: orphan");
    }

    @Test void rejectsDuplicateIdsSelfLoopsAndMissingEndpoints() {
        assertThatThrownBy(() -> compiler.compile(spec(List.of(node("s", NodeType.START), node("s", NodeType.LLM),
                node("e", NodeType.END)), edge("s", "s"), edge("s", "missing"), edge("s", "e"))))
                .hasMessageContaining("Duplicate node ID").hasMessageContaining("Self-loop").hasMessageContaining("Invalid edge endpoints");
    }
}

