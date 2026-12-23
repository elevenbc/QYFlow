package com.qyflow.engine.scheduler;

import com.qyflow.engine.admission.AdmissionRejectedException;
import com.qyflow.engine.checkpoint.CheckpointService;
import com.qyflow.engine.graph.*;
import com.qyflow.engine.nodes.AgentGraphNodeHandler;
import com.qyflow.engine.runtime.*;
import com.qyflow.engine.streaming.RunEvents;
import org.springframework.stereotype.Component;
import org.springframework.beans.factory.annotation.Autowired;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.stream.Collectors;

@Component
public class DagScheduler {
    private final Map<NodeType, NodeHandler> handlers;
    private final EngineExecutors pools;
    private final EngineProperties properties;
    private final CheckpointService checkpoints;
    private final LongAdder acceptedNodes = new LongAdder(), skippedNodes = new LongAdder(),
            failedRuns = new LongAdder(), completedRuns = new LongAdder(), cancelledRuns = new LongAdder();

    public DagScheduler(List<NodeHandler> handlers, EngineExecutors pools, EngineProperties properties) {
        this(handlers, pools, properties, null);
    }

    @Autowired
    public DagScheduler(List<NodeHandler> handlers, EngineExecutors pools, EngineProperties properties,
                        CheckpointService checkpoints) {
        this.handlers = handlers.stream().collect(Collectors.toUnmodifiableMap(NodeHandler::supportedType, handler -> handler));
        this.pools = pools;
        this.properties = properties;
        this.checkpoints = checkpoints;
    }

    public int concurrency(int requested) { return Math.max(1, Math.min(requested, properties.maxConcurrency())); }

    public RunSummary execute(CompiledPlan plan, RunState state, int requestedConcurrency, RunEvents events) {
        return execute(plan, state, requestedConcurrency, events, () -> {});
    }

    public RunSummary execute(CompiledPlan plan, RunState state, int requestedConcurrency, RunEvents events,
                              Runnable checkClusterCancellation) {
        return executeFromCheckpoint(plan, state, requestedConcurrency, events, checkClusterCancellation);
    }

    public RunSummary executeFromCheckpoint(CompiledPlan plan, RunState state, int requestedConcurrency,
                                            RunEvents events, Runnable checkClusterCancellation) {
        int concurrency = concurrency(requestedConcurrency);
        long runStart = System.nanoTime();
        AtomicLong firstToken = new AtomicLong(-1);
        Cancellation scope = new Cancellation();
        Map<String, EdgeState> edges = new LinkedHashMap<>();
        plan.spec().edges().forEach(edge -> edges.put(edge.id(), EdgeState.PENDING));
        Map<String, Integer> unresolved = new HashMap<>();
        plan.incoming().forEach((id, list) -> unresolved.put(id, list.size()));
        Set<String> activated = new HashSet<>();
        Deque<String> ready = new ArrayDeque<>();
        ready.add(plan.startId());
        activated.add(plan.startId());
        CompletionService<NodeExecutionRecord> completions = new ExecutorCompletionService<>(pools.nodeExecutor);
        Map<Future<NodeExecutionRecord>, NodeProgress> running = new LinkedHashMap<>();
        RunStatus status = RunStatus.SUCCEEDED;
        String error = null;
        String cursor = null, pausedNodeId = null;
        Set<String> replayed = new LinkedHashSet<>();
        Map<String, Object> startPayload = new LinkedHashMap<>(Map.of("workflowId", state.workflowId(), "revision", state.revision(),
                "maxConcurrency", concurrency, "executionMode", concurrency == 1 ? "SERIAL" : "PARALLEL"));
        if (state.resumeCheckpoint() != null) {
            startPayload.put("parentRunId", state.parentRunId());
            startPayload.put("resumedFromCheckpointId", state.resumedFromCheckpointId());
        }
        events.emit("run_start", null, startPayload);
        try (AutoCloseable hook = state.cancellation().onCancel(scope::cancel)) {
            checkClusterCancellation.run();
            if (state.resumeCheckpoint() != null) {
                for (String id : plan.topologyOrder()) {
                    NodeExecutionRecord record = state.resumeCheckpoint().nodes().get(id);
                    if (record == null || record.status() == NodeStatus.FAILED) continue;
                    // Keep the merged inputs on resume, even when START is replayed.
                    state.accept(record);
                    replayed.add(id);
                    resolveOutgoing(plan, id, record, edges, unresolved, activated, ready);
                    cursor = id;
                    commit(state, edges, cursor, "RUNNING", concurrency);
                    events.emit("node_replayed", id, Map.of("record", record,
                            "replayedFromCheckpointId", state.resumedFromCheckpointId()));
                }
                ready.removeIf(replayed::contains);
            }
            while (!ready.isEmpty() || !running.isEmpty()) {
                scope.check();
                // Only this coordinator resolves edges, decrements joins and accepts records.
                while (!ready.isEmpty() && running.size() < concurrency) {
                    scope.check();
                    String id = ready.removeFirst();
                    if (replayed.contains(id)) continue;
                    NodeSpec node = plan.nodes().get(id);
                    if (!activated.contains(id)) {
                        Instant now = Instant.now();
                        NodeExecutionRecord skipped = NodeExecutionRecord.of(id, node.name(), now, now, 0, null, 0, NodeResult.skipped());
                        state.accept(skipped);
                        skippedNodes.increment();
                        resolveOutgoing(plan, id, skipped, edges, unresolved, activated, ready);
                        cursor = id;
                        commit(state, edges, cursor, "RUNNING", concurrency);
                        events.emit("node_skipped", id, Map.of("record", skipped));
                    } else {
                        checkClusterCancellation.run();
                        scope.check();
                        NodeProgress progress = new NodeProgress(node);
                        Future<NodeExecutionRecord> future = completions.submit(() ->
                                executeNode(progress, state, scope, events, runStart, firstToken));
                        running.put(future, progress);
                    }
                }
                if (running.isEmpty()) continue;
                Future<NodeExecutionRecord> future = completions.poll(25, TimeUnit.MILLISECONDS);
                if (future == null) continue;
                NodeExecutionRecord record = future.get();
                scope.check();
                if (record.nodeId().equals(plan.startId())) state.acceptStart(record);
                else state.accept(record);
                running.remove(future);
                acceptedNodes.increment();
                if (record.status() == NodeStatus.SKIPPED) skippedNodes.increment();
                cursor = record.nodeId();
                boolean paused = AgentGraphNodeHandler.APPROVAL_REQUIRED.equals(record.errorCode());
                boolean rejected = AdmissionRejectedException.ERROR_CODE.equals(record.errorCode());
                if (!paused && !rejected) resolveOutgoing(plan, record.nodeId(), record, edges, unresolved, activated, ready);
                commit(state, edges, cursor, "RUNNING", concurrency);
                Map<String, Object> payload = record.errorCode() == null ? Map.of("record", record)
                        : Map.of("record", record, "errorCode", record.errorCode());
                events.emit(record.status() == NodeStatus.SKIPPED ? "node_skipped" : "node_end", record.nodeId(), payload);
                if (paused) {
                    status = RunStatus.PAUSED;
                    pausedNodeId = record.nodeId();
                    error = record.errorMessage();
                    break;
                }
                if (rejected) {
                    status = RunStatus.REJECTED;
                    error = record.errorMessage();
                    break;
                }
                if (record.status() == NodeStatus.FAILED && plan.outgoing().get(record.nodeId()).stream()
                        .noneMatch(edge -> edge.kind() == EdgeKind.ON_ERROR)) {
                    status = RunStatus.FAILED;
                    error = Objects.toString(record.errorMessage(), "Node failed: " + record.nodeId());
                    break;
                }
            }
        } catch (CancellationException | InterruptedException ex) {
            status = RunStatus.CANCELLED;
            error = Objects.toString(state.cancelReason(), "Execution interrupted");
            if (ex instanceof InterruptedException) Thread.currentThread().interrupt();
        } catch (Exception ex) {
            status = state.cancelled() ? RunStatus.CANCELLED : RunStatus.FAILED;
            error = Objects.toString(ex.getMessage(), ex.getClass().getSimpleName());
        } finally {
            scope.cancel();
            for (var entry : running.entrySet()) {
                Future<NodeExecutionRecord> future = entry.getKey();
                NodeExecutionRecord record = null;
                if (future.isDone() && !future.isCancelled()) {
                    try { record = future.get(); }
                    catch (ExecutionException | CancellationException ignored) {}
                    catch (InterruptedException ex) { Thread.currentThread().interrupt(); }
                }
                future.cancel(true);
                if (record == null) record = entry.getValue().interrupted("Node execution aborted");
                if (record != null) {
                    if (record.nodeId().equals(plan.startId())) state.acceptStart(record);
                    else state.accept(record);
                    acceptedNodes.increment();
                    if (record.status() == NodeStatus.SKIPPED) skippedNodes.increment();
                    if (record.status() != NodeStatus.FAILED) {
                        resolveOutgoing(plan, record.nodeId(), record, edges, unresolved, activated, ready);
                    }
                    cursor = record.nodeId();
                    commit(state, edges, cursor, "RUNNING", concurrency);
                    events.emit("node_end", record.nodeId(), record.errorCode() == null ? Map.of("record", record)
                            : Map.of("record", record, "errorCode", record.errorCode()));
                }
            }
            state.finish();
        }
        if (state.cancelled()) {
            status = RunStatus.CANCELLED;
            error = Objects.toString(state.cancelReason(), "Cancelled");
        }
        String checkpointId = commit(state, edges, pausedNodeId == null ? cursor : pausedNodeId,
                status == RunStatus.SUCCEEDED ? "COMPLETED" : status.name(), concurrency);
        if (status != RunStatus.SUCCEEDED) {
            // Terminal runs never release another join. Unresolved edges cannot be taken.
            edges.replaceAll((id, edge) -> edge == EdgeState.PENDING ? EdgeState.SKIPPED : edge);
        }
        List<NodeExecutionRecord> timeline = state.outputs().values().stream()
                .sorted(Comparator.comparing(NodeExecutionRecord::startedAt).thenComparing(NodeExecutionRecord::nodeId)).toList();
        TokenUsage total = timeline.stream().filter(record -> !replayed.contains(record.nodeId()))
                .map(NodeExecutionRecord::tokenUsage).reduce(TokenUsage.ZERO, TokenUsage::plus);
        String output = plan.topologyOrder().stream().filter(id -> plan.nodes().get(id).type() == NodeType.END)
                .map(state.outputs()::get).filter(Objects::nonNull).filter(record -> record.status() == NodeStatus.SUCCEEDED)
                .map(NodeExecutionRecord::textOutput).filter(Objects::nonNull).collect(Collectors.joining("\n"));
        RunSummary summary = new RunSummary(state.runId(), state.workflowId(), state.revision(), state.tenantId(),
                concurrency == 1 ? "SERIAL" : "PARALLEL", concurrency, status,
                firstToken.get() < 0 ? null : firstToken.get(), elapsed(runStart),
                total.promptTokens(), total.completionTokens(), timeline, output, error, state.startedAt(), state.finishedAt(), edges,
                state.parentRunId(), state.resumedFromCheckpointId(), replayed);
        switch (status) {
            case SUCCEEDED -> completedRuns.increment();
            case FAILED, REJECTED -> failedRuns.increment();
            case CANCELLED -> cancelledRuns.increment();
            case PAUSED -> {}
            default -> throw new IllegalStateException();
        }
        String terminal = switch (status) {
            case SUCCEEDED -> "run_end";
            case FAILED, REJECTED -> "run_error";
            case CANCELLED -> "run_cancelled";
            case PAUSED -> "run_paused";
            default -> throw new IllegalStateException();
        };
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("summary", summary);
        if (checkpointId != null) payload.put("checkpointId", checkpointId);
        if (status == RunStatus.REJECTED) payload.put("errorCode", AdmissionRejectedException.ERROR_CODE);
        if (status == RunStatus.PAUSED) payload.put("pausedNodeId", pausedNodeId);
        events.emit(terminal, null, payload);
        return summary;
    }

    private String commit(RunState state, Map<String, EdgeState> edges, String cursor, String status, int concurrency) {
        return checkpoints == null ? null : checkpoints.commit(state, edges, cursor, status, concurrency);
    }

    private void resolveOutgoing(CompiledPlan plan, String id, NodeExecutionRecord record,
                                 Map<String, EdgeState> edges, Map<String, Integer> unresolved,
                                 Set<String> activated, Deque<String> ready) {
        for (EdgeSpec edge : plan.outgoing().get(id)) {
            boolean taken = switch (record.status()) {
                case SKIPPED -> false;
                case FAILED -> edge.kind() == EdgeKind.ON_ERROR;
                case SUCCEEDED -> switch (edge.kind()) {
                    case NORMAL -> true;
                    case ON_ERROR -> false;
                    case TRUE_BRANCH -> Boolean.TRUE.equals(record.branchResult());
                    case FALSE_BRANCH -> Boolean.FALSE.equals(record.branchResult());
                };
            };
            if (!edges.replace(edge.id(), EdgeState.PENDING, taken ? EdgeState.TAKEN : EdgeState.SKIPPED)) {
                throw new IllegalStateException("Edge already resolved: " + edge.id());
            }
            if (taken) activated.add(edge.target());
            if (unresolved.compute(edge.target(), (key, count) -> count - 1) == 0) ready.addLast(edge.target());
        }
    }

    private NodeExecutionRecord executeNode(NodeProgress progress, RunState state, Cancellation scope,
                                            RunEvents events, long runStart, AtomicLong firstToken) throws Exception {
        NodeSpec node = progress.node;
        progress.start(scope, events);
        RetryPolicy retry = node.retry();
        NodeResult result = NodeResult.failed("No attempt executed");
        int attempts = 0;
        Long ttft = null;
        while (attempts <= retry.maxRetries()) {
            scope.check();
            attempts++;
            long timeout = node.timeoutMs() == null ? properties.defaultTimeoutMs() : node.timeoutMs();
            Attempt attempt = new Attempt(attempts, node.id(), events, runStart, firstToken, timeout);
            progress.beginAttempt(attempt);
            Cancellation cancellation = new Cancellation();
            Future<AttemptCompletion> future = null;
            try (AutoCloseable hook = scope.onCancel(cancellation::cancel);
                 AutoCloseable interrupt = cancellation.onCancel(attempt::close)) {
                cancellation.check();
                NodeContext ctx = new NodeContext(state, attempts, cancellation, attempt::token, attempt::checkpoint);
                NodeHandler handler = handlers.get(node.type());
                if (handler == null) throw new IllegalStateException("Missing handler for " + node.type());
                future = pools.timedNodeExecutor.submit(() -> {
                    try {
                        cancellation.check();
                        return new AttemptCompletion(handler.execute(node, ctx), System.nanoTime());
                    } finally {
                        attempt.close();
                    }
                });
                while (true) {
                    cancellation.check();
                    long remaining = attempt.deadline - System.nanoTime();
                    if (remaining <= 0 && !future.isDone()) throw new TimeoutException();
                    try {
                        AttemptCompletion completion = future.get(Math.max(0, Math.min(remaining,
                                TimeUnit.MILLISECONDS.toNanos(25))), TimeUnit.NANOSECONDS);
                        if (completion.completedAt() > attempt.deadline) throw new TimeoutException();
                        result = completion.result() == null ? NodeResult.failed("Handler returned no result") : completion.result();
                        break;
                    } catch (TimeoutException ex) {
                        if (System.nanoTime() >= attempt.deadline) throw ex;
                    }
                }
                ttft = attempt.close();
            } catch (TimeoutException ex) {
                ttft = attempt.close();
                result = attempt.failure("Node timed out");
            } catch (CancellationException | InterruptedException ex) {
                throw ex;
            } catch (Exception ex) {
                Throwable cause = ex instanceof ExecutionException && ex.getCause() != null ? ex.getCause() : ex;
                ttft = attempt.close();
                String code = cause instanceof AdmissionRejectedException ? AdmissionRejectedException.ERROR_CODE : null;
                result = attempt.failure(Objects.toString(cause.getMessage(), cause.getClass().getSimpleName()), code);
            } finally {
                attempt.close();
                cancellation.cancel();
                if (future != null && !future.isDone()) future.cancel(true);
                pools.timedNodeExecutor.purge();
            }
            scope.check();
            if (result.status() != NodeStatus.FAILED || result.errorCode() != null || attempts > retry.maxRetries()) break;
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(retry.backoffMs());
            while (System.nanoTime() < deadline) {
                scope.check();
                Thread.sleep(Math.min(25, Math.max(1, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime()))));
            }
        }
        return NodeExecutionRecord.of(node.id(), node.name(), progress.started, Instant.now(), elapsed(progress.start), ttft, attempts, result);
    }

    private static long elapsed(long start) { return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start); }

    private record AttemptCompletion(NodeResult result, long completedAt) {}

    private static final class NodeProgress {
        private final NodeSpec node;
        private Instant started;
        private long start;
        private Attempt attempt;
        private boolean closed;

        NodeProgress(NodeSpec node) { this.node = node; }

        synchronized void start(Cancellation scope, RunEvents events) {
            if (closed) throw new CancellationException();
            scope.check();
            started = Instant.now();
            start = System.nanoTime();
            events.emit("node_start", node.id(), Map.of("name", Objects.toString(node.name(), node.id()), "nodeType", node.type().name()));
        }

        synchronized void beginAttempt(Attempt attempt) {
            if (closed) throw new CancellationException();
            this.attempt = attempt;
        }

        synchronized NodeExecutionRecord interrupted(String reason) {
            closed = true;
            if (started == null) return null;
            Long ttft = attempt == null ? null : attempt.close();
            NodeResult result = attempt == null ? NodeResult.failed(reason) : attempt.failure(reason);
            return NodeExecutionRecord.of(node.id(), node.name(), started, Instant.now(), elapsed(start), ttft,
                    attempt == null ? 0 : attempt.id, result);
        }
    }

    private static final class Attempt {
        private final int id;
        private final String nodeId;
        private final RunEvents events;
        private final long start = System.nanoTime(), runStart, deadline;
        private final AtomicLong runFirstToken;
        private boolean open = true;
        private Long ttft;
        private Map<String, Object> snapshot = Map.of();

        Attempt(int id, String nodeId, RunEvents events, long runStart, AtomicLong runFirstToken, long timeoutMs) {
            this.id = id;
            this.nodeId = nodeId;
            this.events = events;
            this.runStart = runStart;
            this.runFirstToken = runFirstToken;
            this.deadline = start + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        }
        synchronized void token(String ignored, String delta) {
            if (!open || System.nanoTime() >= deadline) return;
            if (ttft == null) ttft = elapsed(start);
            runFirstToken.compareAndSet(-1, elapsed(runStart));
            events.emit("node_token", nodeId, Map.of("delta", delta, "attemptId", id));
        }
        synchronized Long close() {
            open = false;
            return ttft;
        }

        synchronized void checkpoint(Map<String, Object> state) {
            if (open && System.nanoTime() < deadline) snapshot = ImmutableValues.map(state);
        }

        synchronized NodeResult failure(String message) {
            return failure(message, null);
        }

        @SuppressWarnings("unchecked")
        synchronized NodeResult failure(String message, String errorCode) {
            Map<String, Object> outputs = snapshot.isEmpty() ? Map.of() : Map.of("resumeState", snapshot);
            List<Map<String, Object>> trace = (List<Map<String, Object>>) snapshot.getOrDefault("trace", List.of());
            return new NodeResult(NodeStatus.FAILED, outputs, null, TokenUsage.ZERO, null, trace, message, errorCode);
        }
    }

    public Map<String, Object> counters() {
        return Map.of("acceptedNodes", acceptedNodes.sum(), "skippedNodes", skippedNodes.sum(),
                "completedRuns", completedRuns.sum(), "failedRuns", failedRuns.sum(), "cancelledRuns", cancelledRuns.sum());
    }
}

