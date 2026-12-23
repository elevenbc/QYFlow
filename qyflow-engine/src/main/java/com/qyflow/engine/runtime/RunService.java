package com.qyflow.engine.runtime;

import com.qyflow.engine.api.RunRequest;
import com.qyflow.engine.graph.*;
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

    public RunService(WorkflowRepository workflows, RunHistoryRepository history, GraphCompiler compiler,
                      DagScheduler scheduler, EngineExecutors pools) {
        this.workflows = workflows;
        this.history = history;
        this.compiler = compiler;
        this.scheduler = scheduler;
        this.pools = pools;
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
            var resolved = workflows.resolve(request.workflowId(), request.revision(), request.published());
            plan = resolved.plan();
            revision = resolved.revision();
            id = request.workflowId();
        }
        return new Prepared(plan, revision, id, tenant, ImmutableValues.map(request.inputs()), scheduler.concurrency(request.concurrency()));
    }

    public RunState newState(Prepared prepared) {
        return new RunState(UUID.randomUUID().toString(), prepared.workflowId(), prepared.revision(), prepared.tenantId(), prepared.inputs());
    }

    public Active submit(Prepared prepared, RunState state, int concurrency, Consumer<RunEvent> sink, Runnable onComplete) {
        CompletableFuture<RunSummary> completion = new CompletableFuture<>();
        Active handle = new Active(state, completion);
        active.put(state.runId(), handle);
        try {
            pools.runExecutor.execute(() -> {
                AtomicReference<RunEvent> terminal = new AtomicReference<>();
                RunEvents events = new RunEvents(state.runId(), event -> {
                    switch (event.type()) {
                        case "run_end", "run_error", "run_cancelled" -> terminal.set(event);
                        default -> sink.accept(event);
                    }
                });
                try {
                    RunSummary summary = scheduler.execute(prepared.plan(), state, concurrency, events);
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
                    try {
                        // Once the terminal frame is visible, its history can already be queried.
                        if (terminal.get() != null) sink.accept(terminal.get());
                    } finally { onComplete.run(); }
                }
            });
        } catch (RejectedExecutionException ex) {
            active.remove(state.runId(), handle);
            throw ex;
        }
        return handle;
    }

    public RunSummary execute(Prepared prepared, int concurrency) throws Exception {
        Active handle = submit(prepared, newState(prepared), concurrency, event -> {}, () -> {});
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
        if (handle == null) {
            history.get(id);
            return false;
        }
        return handle.state().cancel(CancelReason.USER_REQUESTED);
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

