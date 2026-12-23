package com.qyflow.engine.scheduler;

import com.qyflow.engine.admission.AdmissionRejectedException;
import com.qyflow.engine.graph.*;
import com.qyflow.engine.runtime.*;
import com.qyflow.engine.streaming.RunEvents;
import org.springframework.stereotype.Component;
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
    private final LongAdder acceptedNodes = new LongAdder(), skippedNodes = new LongAdder(),
            failedRuns = new LongAdder(), completedRuns = new LongAdder(), cancelledRuns = new LongAdder();

    public DagScheduler(List<NodeHandler> handlers, EngineExecutors pools, EngineProperties properties) {
        this.handlers = handlers.stream().collect(Collectors.toUnmodifiableMap(NodeHandler::supportedType, handler -> handler));
        this.pools = pools;
        this.properties = properties;
    }

    public int concurrency(int requested) { return Math.max(1, Math.min(requested, properties.maxConcurrency())); }

    public RunSummary execute(CompiledPlan plan, RunState state, int requestedConcurrency, RunEvents events) {
        return execute(plan, state, requestedConcurrency, events, () -> {});
    }

    public RunSummary execute(CompiledPlan plan, RunState state, int requestedConcurrency, RunEvents events,
                              Runnable checkClusterCancellation) {
        checkClusterCancellation.run();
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
        events.emit("run_start", null, Map.of("workflowId", state.workflowId(), "revision", state.revision(),
                "maxConcurrency", concurrency, "executionMode", concurrency == 1 ? "SERIAL" : "PARALLEL"));
        try (AutoCloseable hook = state.cancellation().onCancel(scope::cancel)) {
            while (!ready.isEmpty() || !running.isEmpty()) {
                scope.check();
                // Only this coordinator resolves edges, decrements joins and accepts records.
                while (!ready.isEmpty() && running.size() < concurrency) {
                    scope.check();
                    String id = ready.removeFirst();
                    NodeSpec node = plan.nodes().get(id);
                    if (!activated.contains(id)) {
                        Instant now = Instant.now();
                        NodeExecutionRecord skipped = NodeExecutionRecord.of(id, node.name(), now, now, 0, null, 0, NodeResult.skipped());
                        state.accept(skipped);
                        skippedNodes.increment();
                        events.emit("node_skipped", id, Map.of("record", skipped));
                        resolveOutgoing(plan, id, skipped, edges, unresolved, activated, ready);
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
                Map<String, Object> payload = record.errorCode() == null ? Map.of("record", record)
                        : Map.of("record", record, "errorCode", record.errorCode());
                events.emit(record.status() == NodeStatus.SKIPPED ? "node_skipped" : "node_end", record.nodeId(), payload);
                if (AdmissionRejectedException.ERROR_CODE.equals(record.errorCode())) {
                    status = RunStatus.REJECTED;
                    error = record.errorMessage();
                    break;
                }
                resolveOutgoing(plan, record.nodeId(), record, edges, unresolved, activated, ready);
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
            running.keySet().forEach(future -> future.cancel(true));
            for (NodeProgress progress : running.values()) {
                NodeExecutionRecord record = progress.interrupted("Node execution aborted");
                if (record != null) {
                    state.accept(record);
                    acceptedNodes.increment();
                    events.emit("node_end", record.nodeId(), Map.of("record", record));
                }
            }
            state.finish();
        }
        if (state.cancelled()) {
            status = RunStatus.CANCELLED;
            error = Objects.toString(state.cancelReason(), "Cancelled");
        }
        if (status != RunStatus.SUCCEEDED) {
            // Terminal runs never release another join. Unresolved edges cannot be taken.
            edges.replaceAll((id, edge) -> edge == EdgeState.PENDING ? EdgeState.SKIPPED : edge);
        }
        List<NodeExecutionRecord> timeline = state.outputs().values().stream()
                .sorted(Comparator.comparing(NodeExecutionRecord::startedAt).thenComparing(NodeExecutionRecord::nodeId)).toList();
        TokenUsage total = timeline.stream().map(NodeExecutionRecord::tokenUsage).reduce(TokenUsage.ZERO, TokenUsage::plus);
        String output = plan.topologyOrder().stream().filter(id -> plan.nodes().get(id).type() == NodeType.END)
                .map(state.outputs()::get).filter(Objects::nonNull).filter(record -> record.status() == NodeStatus.SUCCEEDED)
                .map(NodeExecutionRecord::textOutput).filter(Objects::nonNull).collect(Collectors.joining("\n"));
        RunSummary summary = new RunSummary(state.runId(), state.workflowId(), state.revision(), state.tenantId(),
                concurrency == 1 ? "SERIAL" : "PARALLEL", concurrency, status,
                firstToken.get() < 0 ? null : firstToken.get(), elapsed(runStart),
                total.promptTokens(), total.completionTokens(), timeline, output, error, state.startedAt(), state.finishedAt(), edges);
        switch (status) {
            case SUCCEEDED -> completedRuns.increment();
            case FAILED, REJECTED -> failedRuns.increment();
            case CANCELLED -> cancelledRuns.increment();
            default -> throw new IllegalStateException();
        }
        String terminal = switch (status) {
            case SUCCEEDED -> "run_end";
            case FAILED, REJECTED -> "run_error";
            case CANCELLED -> "run_cancelled";
            default -> throw new IllegalStateException();
        };
        Map<String, Object> payload = status == RunStatus.REJECTED
                ? Map.of("summary", summary, "errorCode", AdmissionRejectedException.ERROR_CODE)
                : Map.of("summary", summary);
        events.emit(terminal, null, payload);
        return summary;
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

