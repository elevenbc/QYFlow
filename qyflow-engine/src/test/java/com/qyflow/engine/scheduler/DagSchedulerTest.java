package com.qyflow.engine.scheduler;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.qyflow.engine.graph.*;
import com.qyflow.engine.nodes.*;
import com.qyflow.engine.runtime.*;
import com.qyflow.engine.storage.DemoWorkflows;
import com.qyflow.engine.streaming.*;
import org.junit.jupiter.api.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static com.qyflow.engine.TestFixtures.*;
import static org.assertj.core.api.Assertions.*;

class DagSchedulerTest {
    private EngineExecutors pools;
    private DagScheduler scheduler;
    private final GraphCompiler compiler = new GraphCompiler();

    @BeforeEach void setup() {
        pools = new EngineExecutors(properties());
        scheduler = scheduler(new LlmNodeHandler(new OpenAiModelClient(new ObjectMapper()), properties()), new EndNodeHandler());
    }

    @AfterEach void cleanup() { pools.close(); }

    private DagScheduler scheduler(NodeHandler llm, NodeHandler end) {
        return new DagScheduler(List.of(new StartNodeHandler(), end, llm, new ConditionNodeHandler()), pools, properties());
    }

    private RunSummary run(WorkflowSpec spec, Map<String, Object> inputs, int concurrency) {
        RunState state = state(inputs);
        return scheduler.execute(compiler.compile(spec), state, concurrency, new RunEvents(state.runId(), event -> {}));
    }

    private NodeExecutionRecord record(RunSummary run, String id) {
        return run.timeline().stream().filter(item -> item.nodeId().equals(id)).findFirst().orElseThrow();
    }

    @Test void serialAndParallelDiamondExactOnceWithSameOutputAndTokens() {
        AtomicInteger joins = new AtomicInteger(), ends = new AtomicInteger();
        LlmNodeHandler delegate = new LlmNodeHandler(new OpenAiModelClient(new ObjectMapper()), properties());
        NodeHandler llm = new NodeHandler() {
            public NodeType supportedType() { return NodeType.LLM; }
            public NodeResult execute(NodeSpec node, NodeContext ctx) throws Exception {
                if (node.id().equals("j")) joins.incrementAndGet();
                return delegate.execute(node, ctx);
            }
        };
        NodeHandler end = new NodeHandler() {
            public NodeType supportedType() { return NodeType.END; }
            public NodeResult execute(NodeSpec node, NodeContext ctx) {
                ends.incrementAndGet();
                return new EndNodeHandler().execute(node, ctx);
            }
        };
        scheduler = scheduler(llm, end);
        RunSummary serial = run(DemoWorkflows.diamond(), Map.of("topic", "AI"), 1);
        assertThat(joins.get()).isEqualTo(1);
        assertThat(ends.get()).isEqualTo(1);
        RunSummary parallel = run(DemoWorkflows.diamond(), Map.of("topic", "AI"), 4);
        assertThat(joins.get()).isEqualTo(2);
        assertThat(ends.get()).isEqualTo(2);
        assertThat(serial.status()).isEqualTo(RunStatus.SUCCEEDED);
        assertThat(parallel.status()).isEqualTo(RunStatus.SUCCEEDED);
        assertThat(parallel.outputText()).isEqualTo(serial.outputText());
        assertThat(parallel.totalPromptTokens()).isEqualTo(serial.totalPromptTokens());
        assertThat(parallel.totalCompletionTokens()).isEqualTo(serial.totalCompletionTokens()).isPositive();
        assertThat(parallel.durationMs()).isLessThan((long) (serial.durationMs() * 0.85));
        assertThat(parallel.timeline()).hasSize(6);
        assertThat(record(parallel, "c").status()).isEqualTo(NodeStatus.SKIPPED);
        assertThat(parallel.edgeStates().get("a-c")).isEqualTo(EdgeState.SKIPPED);
        assertThat(record(parallel, "j").startedAt()).isAfterOrEqualTo(record(parallel, "b").finishedAt());
    }

    @Test void compensationTakenOnlyOnFailure() {
        RunSummary failedBranch = run(DemoWorkflows.diamond(), Map.of("topic", "AI", "failA", true), 4);
        assertThat(failedBranch.status()).isEqualTo(RunStatus.SUCCEEDED);
        assertThat(record(failedBranch, "a").status()).isEqualTo(NodeStatus.FAILED);
        assertThat(record(failedBranch, "c").status()).isEqualTo(NodeStatus.SUCCEEDED);
        assertThat(failedBranch.edgeStates()).containsEntry("a-c", EdgeState.TAKEN).containsEntry("a-j", EdgeState.SKIPPED);
        RunSummary success = run(DemoWorkflows.diamond(), Map.of("topic", "AI"), 4);
        assertThat(record(success, "c").status()).isEqualTo(NodeStatus.SKIPPED);
        assertThat(success.edgeStates()).containsEntry("a-c", EdgeState.SKIPPED).containsEntry("c-j", EdgeState.SKIPPED);
    }

    @Test void conditionResolvesBothPathsAndSkipsUnchosenDescendants() {
        // Use a multi-level false path and a shared join.
        WorkflowSpec spec = spec(List.of(node("s", NodeType.START),
                node("gate", NodeType.CONDITION, Map.of("left", "{{inputs.approved}}", "right", true, "operator", "equals")),
                node("yes", NodeType.LLM, Map.of("prompt", "yes", "ttftMs", 0, "streamMs", 0)),
                node("no", NodeType.LLM, Map.of("prompt", "no", "ttftMs", 0, "streamMs", 0)),
                node("desc", NodeType.LLM, Map.of("prompt", "desc", "ttftMs", 0, "streamMs", 0)),
                node("end", NodeType.END, Map.of("template", "{{nodes.yes.output}}{{nodes.desc.output}}"))),
                edge("s", "gate"), edge("gate", "yes", EdgeKind.TRUE_BRANCH), edge("gate", "no", EdgeKind.FALSE_BRANCH),
                edge("no", "desc"), edge("yes", "end"), edge("desc", "end"));
        RunSummary yes = run(spec, Map.of("approved", true), 4);
        RunSummary no = run(spec, Map.of("approved", false), 1);
        assertThat(yes.status()).isEqualTo(RunStatus.SUCCEEDED);
        assertThat(no.status()).isEqualTo(RunStatus.SUCCEEDED);
        assertThat(record(yes, "no").status()).isEqualTo(NodeStatus.SKIPPED);
        assertThat(record(yes, "desc").status()).isEqualTo(NodeStatus.SKIPPED);
        assertThat(record(no, "yes").status()).isEqualTo(NodeStatus.SKIPPED);
        assertThat(record(no, "desc").status()).isEqualTo(NodeStatus.SUCCEEDED);
        assertThat(yes.edgeStates()).containsEntry("gate-yes-TRUE_BRANCH", EdgeState.TAKEN)
                .containsEntry("gate-no-FALSE_BRANCH", EdgeState.SKIPPED);
        assertThat(no.edgeStates()).containsEntry("gate-yes-TRUE_BRANCH", EdgeState.SKIPPED)
                .containsEntry("gate-no-FALSE_BRANCH", EdgeState.TAKEN);
    }

    @Test void timeoutRetryDiscardsLateAttemptOutputAndTokens() throws Exception {
        CountDownLatch lateReturned = new CountDownLatch(1);
        AtomicBoolean lateTokenRejected = new AtomicBoolean();
        NodeHandler handler = new NodeHandler() {
            public NodeType supportedType() { return NodeType.LLM; }
            public NodeResult execute(NodeSpec node, NodeContext ctx) {
                if (ctx.attemptId() == 1) {
                    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(300);
                    while (System.nanoTime() < deadline) {
                        try { Thread.sleep(20); } catch (InterruptedException ignored) {}
                    }
                    try { ctx.emitToken(node.id(), "late"); }
                    catch (CancellationException ex) { lateTokenRejected.set(true); }
                    lateReturned.countDown();
                    return NodeResult.success(Map.of("output", "wrong"), "wrong");
                }
                ctx.emitToken(node.id(), "accepted");
                return NodeResult.success(Map.of("output", "accepted"), "accepted");
            }
        };
        scheduler = scheduler(handler, new EndNodeHandler());
        NodeSpec timed = new NodeSpec("llm", NodeType.LLM, "Timed", new Position(0, 0), Map.of(),
                new RetryPolicy(1, 0, false), 100);
        WorkflowSpec spec = spec(List.of(node("s", NodeType.START), timed, node("e", NodeType.END,
                Map.of("template", "{{nodes.llm.output}}"))), edge("s", "llm"), edge("llm", "e"));
        RunState state = state(Map.of());
        List<RunEvent> events = new CopyOnWriteArrayList<>();
        RunSummary run = scheduler.execute(compiler.compile(spec), state, 4, new RunEvents(state.runId(), events::add));
        assertThat(run.status()).isEqualTo(RunStatus.SUCCEEDED);
        assertThat(record(run, "llm").attempts()).isEqualTo(2);
        assertThat(run.outputText()).isEqualTo("accepted");
        assertThat(lateReturned.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(lateTokenRejected).isTrue();
        assertThat(state.outputs().get("llm").textOutput()).isEqualTo("accepted");
        assertThat(events.stream().filter(event -> event.type().equals("node_token")).map(event -> event.payload().get("delta"))).containsExactly("accepted");
        assertThat(events.stream().filter(event -> event.type().equals("node_end") && "e".equals(event.nodeId()))).hasSize(1);
    }

    @Test void cancelAbortsInFlightAndEmitsCancelled() throws Exception {
        CountDownLatch entered = new CountDownLatch(1), aborted = new CountDownLatch(1);
        NodeHandler handler = new NodeHandler() {
            public NodeType supportedType() { return NodeType.LLM; }
            public NodeResult execute(NodeSpec node, NodeContext ctx) throws Exception {
                try (AutoCloseable hook = ctx.cancellation().onCancel(aborted::countDown)) {
                    ctx.checkpoint(Map.of("nextStep", 2, "trace", List.of(Map.of("step", 1, "observation", "checkpoint"))));
                    entered.countDown();
                    while (true) { ctx.checkCancelled(); Thread.sleep(20); }
                }
            }
        };
        scheduler = scheduler(handler, new EndNodeHandler());
        WorkflowSpec spec = spec(List.of(node("s", NodeType.START), node("l", NodeType.LLM), node("e", NodeType.END)),
                edge("s", "l"), edge("l", "e"));
        RunState state = state(Map.of());
        List<RunEvent> events = new CopyOnWriteArrayList<>();
        CompletableFuture<RunSummary> future = CompletableFuture.supplyAsync(() ->
                scheduler.execute(compiler.compile(spec), state, 4, new RunEvents(state.runId(), events::add)));
        assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(state.cancel(CancelReason.USER_REQUESTED)).isTrue();
        assertThat(aborted.await(1, TimeUnit.SECONDS)).isTrue();
        assertThat(future.get(2, TimeUnit.SECONDS).status()).isEqualTo(RunStatus.CANCELLED);
        assertThat(events.getLast().type()).isEqualTo("run_cancelled");
        assertThat(state.outputs().get("l").status()).isEqualTo(NodeStatus.FAILED);
        assertThat(state.outputs().get("l").outputs()).containsKey("resumeState");
        assertThat(state.outputs()).doesNotContainKey("e");
    }

    @Test void unhandledFailureCancelsSiblingAndNeverRunsEnd() throws Exception {
        CountDownLatch entered = new CountDownLatch(1), cancelled = new CountDownLatch(1);
        NodeHandler handler = new NodeHandler() {
            public NodeType supportedType() { return NodeType.LLM; }
            public NodeResult execute(NodeSpec node, NodeContext ctx) throws Exception {
                if (node.id().equals("a")) {
                    assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
                    return NodeResult.failed("primary failure");
                }
                try (AutoCloseable hook = ctx.cancellation().onCancel(cancelled::countDown)) {
                    entered.countDown();
                    while (true) { ctx.checkCancelled(); Thread.sleep(20); }
                }
            }
        };
        scheduler = scheduler(handler, new EndNodeHandler());
        RunSummary summary = run(spec(List.of(node("s", NodeType.START), node("a", NodeType.LLM),
                node("b", NodeType.LLM), node("e", NodeType.END)), edge("s", "a"), edge("s", "b"),
                edge("a", "e"), edge("b", "e")), Map.of(), 4);
        assertThat(summary.status()).isEqualTo(RunStatus.FAILED);
        assertThat(cancelled.await(1, TimeUnit.SECONDS)).isTrue();
        assertThat(summary.timeline()).extracting(NodeExecutionRecord::nodeId).doesNotContain("e");
    }

    @Test void startDefaultsAreVisibleThroughInputTemplates() {
        WorkflowSpec graph = spec(List.of(node("s", NodeType.START,
                        Map.of("required", List.of("topic"), "defaults", Map.of("topic", "default"))),
                node("e", NodeType.END, Map.of("template", "{{inputs.topic}}"))), edge("s", "e"));
        assertThat(run(graph, Map.of(), 1).outputText()).isEqualTo("default");
        assertThat(run(graph, Map.of("topic", "explicit"), 4).outputText()).isEqualTo("explicit");
        assertThat(run(graph, Map.of("topic", ""), 4).status()).isEqualTo(RunStatus.FAILED);
    }
}

