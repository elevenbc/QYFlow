package com.qyflow.engine.graph;

import org.springframework.stereotype.Component;
import java.util.*;

@Component
public class GraphCompiler {
    public CompiledPlan compile(WorkflowSpec spec) {
        if (spec == null) throw new IllegalArgumentException("Workflow is required");
        List<String> errors = syntaxErrors(spec);
        Map<String, NodeSpec> nodes = new LinkedHashMap<>();
        Map<String, List<EdgeSpec>> incoming = new LinkedHashMap<>(), outgoing = new LinkedHashMap<>();
        List<String> starts = new ArrayList<>();
        int ends = 0;
        for (NodeSpec node : spec.nodes()) {
            if (node.id() == null || node.id().isBlank() || node.type() == null) {
                continue;
            }
            if (nodes.putIfAbsent(node.id(), node) != null) {
                continue;
            }
            incoming.put(node.id(), new ArrayList<>());
            outgoing.put(node.id(), new ArrayList<>());
            if (node.type() == NodeType.START) starts.add(node.id());
            if (node.type() == NodeType.END) ends++;
        }
        if (starts.size() != 1) errors.add("Exactly one START is required");
        if (ends == 0) errors.add("At least one END is required");
        for (EdgeSpec edge : spec.edges()) {
            if (!nodes.containsKey(edge.source()) || !nodes.containsKey(edge.target())) {
                errors.add("Invalid edge endpoints: " + edge.id());
                continue;
            }
            if (edge.source().equals(edge.target())) errors.add("Self-loop: " + edge.id());
            if ((edge.kind() == EdgeKind.TRUE_BRANCH || edge.kind() == EdgeKind.FALSE_BRANCH)
                    && nodes.get(edge.source()).type() != NodeType.CONDITION) {
                errors.add("Branch edge must originate at CONDITION: " + edge.id());
            }
            incoming.get(edge.target()).add(edge);
            outgoing.get(edge.source()).add(edge);
        }
        Map<String, Integer> degrees = new LinkedHashMap<>();
        Map<String, CompiledPlan.Fan> fan = new LinkedHashMap<>();
        Deque<String> ready = new ArrayDeque<>();
        nodes.keySet().forEach(id -> {
            int degree = incoming.get(id).size();
            degrees.put(id, degree);
            fan.put(id, new CompiledPlan.Fan(degree, outgoing.get(id).size()));
            if (degree == 0) ready.add(id);
        });
        List<String> order = new ArrayList<>();
        while (!ready.isEmpty()) {
            String id = ready.removeFirst();
            order.add(id);
            for (EdgeSpec edge : outgoing.get(id)) {
                if (degrees.compute(edge.target(), (key, degree) -> degree - 1) == 0) ready.add(edge.target());
            }
        }
        if (order.size() != nodes.size()) errors.add("Graph contains a cycle");
        if (starts.size() == 1) {
            String start = starts.getFirst();
            if (!incoming.get(start).isEmpty()) errors.add("START must have no incoming edges");
            Set<String> reached = new HashSet<>();
            Deque<String> visit = new ArrayDeque<>();
            visit.add(start);
            while (!visit.isEmpty()) {
                String id = visit.removeFirst();
                if (reached.add(id)) outgoing.get(id).forEach(edge -> visit.add(edge.target()));
            }
            nodes.keySet().stream().filter(id -> !reached.contains(id))
                    .forEach(id -> errors.add("Unreachable node: " + id));
        }
        if (!errors.isEmpty()) throw new ValidationException(errors);
        return new CompiledPlan(spec, starts.getFirst(), nodes, outgoing, incoming, order, fan);
    }

    public void validateSyntax(WorkflowSpec spec) {
        if (spec == null) throw new IllegalArgumentException("Workflow is required");
        List<String> errors = syntaxErrors(spec);
        if (!errors.isEmpty()) throw new ValidationException(errors);
    }

    private List<String> syntaxErrors(WorkflowSpec spec) {
        List<String> errors = new ArrayList<>();
        if (spec.schemaVersion() < 1) errors.add("schemaVersion must be positive");
        Set<String> nodeIds = new HashSet<>(), edgeIds = new HashSet<>();
        for (NodeSpec node : spec.nodes()) {
            if (node.id() == null || node.id().isBlank() || node.type() == null) errors.add("Every node requires an id and type");
            else if (!nodeIds.add(node.id())) errors.add("Duplicate node ID: " + node.id());
            if (node.timeoutMs() != null && node.timeoutMs() <= 0) errors.add("Invalid timeout: " + node.id());
            if (!Double.isFinite(node.position().x()) || !Double.isFinite(node.position().y())) errors.add("Invalid position: " + node.id());
        }
        for (EdgeSpec edge : spec.edges()) {
            if (edge.id() == null || edge.id().isBlank() || !edgeIds.add(edge.id())) errors.add("Missing or duplicate edge ID: " + edge.id());
            if (edge.source() == null || edge.source().isBlank() || edge.target() == null || edge.target().isBlank()) {
                errors.add("Every edge requires source and target IDs: " + edge.id());
            }
        }
        return errors;
    }

    public static class ValidationException extends IllegalArgumentException {
        private final List<String> errors;
        public ValidationException(List<String> errors) {
            super(String.join("; ", errors));
            this.errors = List.copyOf(errors);
        }
        public List<String> errors() { return errors; }
    }
}

