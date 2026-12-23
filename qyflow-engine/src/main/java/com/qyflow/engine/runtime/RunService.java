package com.qyflow.engine.runtime;

import com.qyflow.engine.api.RunRequest;
import com.qyflow.engine.graph.*;
import com.qyflow.engine.nodes.GuardedModelExecutor;
import com.qyflow.engine.revision.RevisionCacheService;
import com.qyflow.engine.scheduler.DagScheduler;
import com.qyflow.engine.storage.*;
import com.qyflow.engine.streaming.*;
import jakarta.annotation.PreDestroy;
import org.springframework.stereotype.Service;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.*;

@Service
public class RunService {
    private static final Logger log = LoggerFactory.getLogger(RunService.class);
    public record Prepared(CompiledPlan plan, int revision, String workflowId, String tenantId,
                           Map<String, Object> inputs, int concurrency) {}
    public record Active(RunState state, CompletableFuture<RunSummary> completion) {}
    private final Map<String, Active> active = new ConcurrentHashMap<>();
    private final WorkflowRepository workflows;
    private final RunHistoryRepository history;
    private final GraphCompiler compiler;
    private final DagScheduler scheduler;
    private final EngineExecutors pools;
    private final RevisionCacheService revisions;
    private final ClusterCancellationBus cancellation;

    public RunService(WorkflowRepository workflows, RunHistoryRepository history, GraphCompiler compiler,
                      DagScheduler scheduler, EngineExecutors pools, RevisionCacheService revisions, ClusterCancellationBus cancellation) {
        this.workflows = workflows;
        this.history = history;
        this.compiler = compiler;
        this.scheduler = scheduler;
        this.pools = pools;
        this.revisions = revisions;
        this.cancellation = cancellation;
    }

    public Prepared prepare(RunRequest request) {
        if (request == null || request.concurrency() < 1) throw new IllegalArgumentException("maxConcurrency must be positive");
        String tenant = Objects.toString(request.tenantId(), "default");
        if (tenant.isBlank() || tenant.length() > 128) throw new IllegalArgumentException("Invalid tenantId");
        CompiledPlan plan;
        int revision;
        String id;
        if (request.inlineSpec() != null) {
            plan = compiler.compile(request.inlineSpec());
            revision = 0;
            id = Objects.toString(request.inlineSpec().id(), "inline");
            if (id.isBlank() || id.length() > 128) throw new IllegalArgumentException("Invalid inline workflow id");
        } else {
            if (request.workflowId() == null || request.workflowId().isBlank()) throw new IllegalArgumentException("workflowId is required");
            id = request.workflowId();
            if (request.published() || request.revision() != null) {
                var resolved = revisions.resolve(id, request.revision(), request.cacheMode());
                plan = resolved.plan();
                revision = resolved.revision();
            } else {
                plan = workflows.resolveDraft(id);
                revision = 0;
            }
        }
        return new Prepared(plan, revision, id, tenant, ImmutableValues.map(request.inputs()), scheduler.concurrency(request.concurrency()));
    }

    public RunState newState(Prepared prepared) {
        return new RunState(UUID.randomUUID().toString(), prepared.workflowId(), prepared.revision(), prepared.tenantId(), prepared.inputs());
    }

    public Active submit(Prepared prepared, RunState state, int concurrency, Consumer<RunEvent> sink, Runnable onComplete) {
        return submit(prepared, state, concurrency, sink, onComplete, pools.runExecutor);
    }

    private Active submit(Prepared prepared, RunState state, int concurrency, Consumer<RunEvent> sink,
                          Runnable onComplete, Executor executor) {
        CompletableFuture<RunSummary> completion = new CompletableFuture<>();
        Active handle = new Active(state, completion);
        Cancellation signal = cancellation.register(state);
        active.put(state.runId(), handle);
        try {
            executor.execute(() -> {
                AtomicReference<RunEvent> terminal = new AtomicReference<>();
                RunEvents events = new RunEvents(state.runId(), event -> {
                    switch (event.type()) {
                        case "run_end", "run_error", "run_cancelled" -> terminal.set(event);
                        default -> sink.accept(event);
                    }
                });
                try {
                    RunSummary summary = scheduler.execute(prepared.plan(), state, concurrency, events,
                            () -> cancellation.checkTombstone(state.runId()));
                    history.save(summary);
                    completion.complete(summary);
                } catch (Exception ex) {
                    log.error("Run {} could not be completed", state.runId(), ex);
                    Map<String, Object> error = Map.of("errorMessage", "Run execution or history persistence failed");
                    RunEvent previous = terminal.get();
                    if (previous == null) events.emit("run_error", null, error);
                    else terminal.set(new RunEvent(previous.seq(), previous.runId(), "run_error", null, error, System.currentTimeMillis()));
                    completion.completeExceptionally(ex);
                } finally {
                    active.remove(state.runId(), handle);
                    cancellation.unregister(state.runId(), signal);
                    try {
                        // Once the terminal frame is visible, its history can already be queried.
                        if (terminal.get() != null) sink.accept(terminal.get());
                    } finally { onComplete.run(); }
                }
            });
        } catch (RejectedExecutionException ex) {
            active.remove(state.runId(), handle);
            cancellation.unregister(state.runId(), signal);
            throw ex;
        }
        return handle;
    }

    public RunSummary execute(Prepared prepared, int concurrency) throws Exception {
        return await(submit(prepared, newState(prepared), concurrency, event -> {}, () -> {}));
    }

    public Active submitLabRun(Prepared prepared, GuardedModelExecutor.Scope scope, Executor executor) {
        var state = new RunState(UUID.randomUUID().toString(), prepared.workflowId(), prepared.revision(),
                prepared.tenantId(), prepared.inputs(), scope);
        return submit(prepared, state, prepared.concurrency(), event -> {}, () -> {}, executor);
    }

    private RunSummary await(Active handle) throws Exception {
        try { return handle.completion().get(); }
        catch (InterruptedException ex) {
            handle.state().cancel(CancelReason.USER_REQUESTED);
            Thread.currentThread().interrupt();
            throw ex;
        } catch (ExecutionException ex) {
            if (ex.getCause() instanceof Exception cause) throw cause;
            throw ex;
        }
    }

    public boolean cancel(String id) {
        Active handle = active.get(id);
        if (handle != null) {
            return handle.state().finishedAt() == null && cancellation.requestCancel(id);
        }
        if (!cancellation.redisEnabled()) {
            history.get(id);
            return false;
        }
        return !history.exists(id) && cancellation.requestCancel(id);
    }

    public Object get(String id) {
        Active handle = active.get(id);
        if (handle == null) return history.get(id);
        RunState state = handle.state();
        if (handle.completion().isDone() && !handle.completion().isCompletedExceptionally()) return handle.completion().join();
        return Map.of("runId", state.runId(), "workflowId", state.workflowId(), "revision", state.revision(),
                "tenantId", state.tenantId(), "status", state.cancelled() ? "CANCELLING" : "RUNNING",
                "createdAt", state.startedAt(), "timeline", state.outputs().values());
    }

    public int activeCount() { return active.size(); }

    @PreDestroy public void shutdown() {
        active.values().forEach(run -> run.state().cancel(CancelReason.ENGINE_SHUTDOWN));
    }
}

