package com.qyflow.engine.nodes;

import com.qyflow.engine.graph.*;
import com.qyflow.engine.runtime.*;
import org.junit.jupiter.api.Test;
import java.util.*;
import static com.qyflow.engine.TestFixtures.*;
import static org.assertj.core.api.Assertions.*;

class AgentGraphNodeHandlerTest {
    private final AgentGraphNodeHandler handler = new AgentGraphNodeHandler(new AgentToolRegistry());

    private NodeResult execute(Map<String, Object> config, Map<String, Object> inputs) {
        return handler.execute(node("agent", NodeType.AGENT_GRAPH, config),
                new NodeContext(state(inputs), 1, new Cancellation(), (id, token) -> {}));
    }

    @Test void boundedMultiStepToolExecutionHasStructuredTrace() {
        NodeResult result = execute(Map.of("tools", List.of("search", "calculator"), "maxSteps", 4, "maxToolCalls", 2,
                "toolArgs", Map.of("calculator", Map.of("a", 2, "b", 3)), "task", "{{inputs.topic}}"), Map.of("topic", "AI"));
        assertThat(result.status()).isEqualTo(NodeStatus.SUCCEEDED);
        assertThat(result.trace()).hasSize(3);
        assertThat(result.trace()).extracting(item -> item.get("tool")).containsExactly("search", "calculator", "");
        assertThat(result.trace().get(1).get("observation").toString()).isEqualTo("5");
        assertThat(result.trace().getFirst()).containsKeys("step", "thoughtSummary", "tool", "args", "observation");
        assertThat(result.outputs()).containsEntry("toolCalls", 2);
    }

    @Test void maxStepsAndToolCallsAreHardLimits() {
        NodeResult stepLimit = execute(Map.of("maxSteps", 2, "maxToolCalls", 4, "tools", List.of("search", "risk_check")), Map.of());
        NodeResult callLimit = execute(Map.of("maxSteps", 5, "maxToolCalls", 0), Map.of());
        assertThat(stepLimit.trace()).hasSize(2);
        assertThat(stepLimit.outputs()).containsEntry("toolCalls", 1).containsEntry("budgetLimited", true);
        assertThat(callLimit.trace()).hasSize(1);
        assertThat(callLimit.outputs()).containsEntry("toolCalls", 0);
    }

    @Test void approvalInterruptionCanResumeFromSnapshot() {
        Map<String, Object> config = new LinkedHashMap<>(Map.of("requireApproval", true, "tools", List.of("search", "risk_check")));
        NodeResult interrupted = execute(config, Map.of("topic", "AI"));
        assertThat(interrupted.status()).isEqualTo(NodeStatus.FAILED);
        assertThat(interrupted.errorMessage()).contains("Approval required");
        config.put("resumeState", interrupted.outputs().get("resumeState"));
        NodeResult resumed = execute(config, Map.of("topic", "AI", "approved", true));
        assertThat(resumed.status()).isEqualTo(NodeStatus.SUCCEEDED);
        assertThat(resumed.trace()).hasSize(3);
        Map<String, Object> first = resumed.trace().getFirst();
        config.put("resumeState", Map.of("nextStep", 2, "toolCalls", 1, "nextTool", 1, "trace", List.of(first)));
        NodeResult partlyResumed = execute(config, Map.of("topic", "AI", "approved", true));
        assertThat(partlyResumed.trace()).hasSize(3);
        assertThat(partlyResumed.trace().getFirst()).isEqualTo(first);
        assertThat(partlyResumed.trace().get(1).get("tool")).isEqualTo("risk_check");
    }

    @Test void unknownToolsFailBeforeInvocation() {
        assertThat(execute(Map.of("tools", List.of("shell")), Map.of()).status()).isEqualTo(NodeStatus.FAILED);
    }
}

