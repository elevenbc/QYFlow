package com.qyflow.engine.api;

import com.qyflow.engine.admission.ModelAdmissionService;
import com.qyflow.engine.graph.NodeType;
import com.qyflow.engine.graph.WorkflowSpec;
import com.qyflow.engine.ledger.UsageLedgerRepository;
import com.qyflow.engine.nodes.GuardedModelExecutor;
import com.qyflow.engine.revision.CacheMode;
import com.qyflow.engine.revision.RevisionCacheService;
import com.qyflow.engine.runtime.RunService;
import com.qyflow.engine.runtime.RunStatus;
import com.qyflow.engine.runtime.RunSummary;
import com.qyflow.engine.storage.DemoWorkflows;
import com.qyflow.engine.storage.WorkflowRepository;
import org.springframework.web.bind.annotation.*;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;

@RestController
@RequestMapping("/api/v1/lab")
public class LabController {
    public record Comparison(RunSummary serial, RunSummary parallel, double speedup) {}

    public record CacheRequest(String workflowId, Integer revision, Integer iterations) {}
    public record CacheMeasurement(double p50Ms, double p95Ms, int originReads, double l1HitRate) {}
    public record CacheComparison(String workflowId, int revision, int iterations, Map<CacheMode, CacheMeasurement> results) {}

    public record BurstRequest(Integer totalRequests, Integer poolLimit, Integer modelDelayMs, Integer waitTimeoutMs) {}
    public record BurstResult(String modelPool, int totalRequests, int poolLimit, int modelDelayMs, int waitTimeoutMs,
                              int peakConcurrency, int admittedCount, int rejectedCount, int activeLeasesAfter, int settledRows) {}

    private final RunService runs;
    private final WorkflowRepository workflows;
    private final RevisionCacheService revisions;
    private final ModelAdmissionService admission;
    private final UsageLedgerRepository ledger;

    public LabController(RunService runs, WorkflowRepository workflows, RevisionCacheService revisions,
                         ModelAdmissionService admission, UsageLedgerRepository ledger) {
        this.runs = runs;
        this.workflows = workflows;
        this.revisions = revisions;
        this.admission = admission;
        this.ledger = ledger;
    }

    @PostMapping("/compare")
    public Comparison compare(@RequestBody RunRequest request) throws Exception {
        var prepared = runs.prepare(request);
        if (prepared.concurrency() < 2) throw new IllegalArgumentException("Comparison requires parallel concurrency of at least 2");
        RunSummary serial = runs.execute(prepared, 1);
        RunSummary parallel = runs.execute(prepared, prepared.concurrency());
        return new Comparison(serial, parallel, (double) serial.durationMs() / Math.max(1, parallel.durationMs()));
    }

    @PostMapping("/cache-compare")
    public CacheComparison cacheCompare(@RequestBody CacheRequest request) {
        if (request.workflowId() == null || request.workflowId().isBlank()) throw new IllegalArgumentException("workflowId is required");
        int iterations = bounded(request.iterations(), 20, 1, 200, "iterations");
        int revision = request.revision() == null ? workflows.publishedRevision(request.workflowId()) : request.revision();
        Map<CacheMode, CacheMeasurement> results = new EnumMap<>(CacheMode.class);
        results.put(CacheMode.DIRECT_DB, measure(request.workflowId(), revision, iterations, CacheMode.DIRECT_DB));
        revisions.evictLocal(request.workflowId(), revision);
        results.put(CacheMode.L1_ONLY, measure(request.workflowId(), revision, iterations, CacheMode.L1_ONLY));
        if (revisions.redisAvailable()) {
            revisions.evictLocal(request.workflowId(), revision);
            results.put(CacheMode.L1_L2, measure(request.workflowId(), revision, iterations, CacheMode.L1_L2));
        }
        return new CacheComparison(request.workflowId(), revision, iterations, results);
    }

    private CacheMeasurement measure(String workflowId, int revision, int iterations, CacheMode mode) {
        long[] elapsed = new long[iterations];
        int originReads = 0, hits = 0;
        for (int i = 0; i < iterations; i++) {
            long start = System.nanoTime();
            var result = revisions.resolve(workflowId, revision, mode);
            elapsed[i] = System.nanoTime() - start;
            originReads += result.originReads();
            if (result.l1Hit()) hits++;
        }
        Arrays.sort(elapsed);
        return new CacheMeasurement(percentileMs(elapsed, 0.50), percentileMs(elapsed, 0.95), originReads,
                (double) hits / iterations);
    }

    private static double percentileMs(long[] samples, double quantile) {
        return samples[(int) Math.ceil(samples.length * quantile) - 1] / 1_000_000.0;
    }

    @PostMapping("/admission-burst")
    public BurstResult admissionBurst(@RequestBody BurstRequest request) throws Exception {
        int totalRequests = bounded(request.totalRequests(), 16, 1, 64, "totalRequests");
        int poolLimit = bounded(request.poolLimit(), 4, 0, 64, "poolLimit");
        int modelDelay = bounded(request.modelDelayMs(), 250, 0, 30_000, "modelDelayMs");
        int waitTimeout = bounded(request.waitTimeoutMs(), 0, 0, 30_000, "waitTimeoutMs");
        String pool = "lab-" + UUID.randomUUID();
        var probe = new GuardedModelExecutor.UpstreamProbe();
        var scope = new GuardedModelExecutor.Scope(new ModelAdmissionService.Limits(poolLimit, poolLimit, waitTimeout), probe);
        var prepared = runs.prepare(new RunRequest(null, null, "lab", Map.of(), 1, false, burstWorkflow(pool, modelDelay)));
        List<String> runIds = new ArrayList<>(totalRequests);
        int admitted = 0, rejected = 0;
        // A burst launches all requests concurrently, even when the normal HTTP run pool is smaller than the burst.
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<RunService.Active> handles = new ArrayList<>(totalRequests);
            for (int i = 0; i < totalRequests; i++) handles.add(runs.submitLabRun(prepared, scope, executor));
            for (RunService.Active handle : handles) {
                RunSummary summary = handle.completion().get();
                runIds.add(summary.runId());
                if (summary.status() == RunStatus.SUCCEEDED) admitted++;
                else if (summary.status() == RunStatus.REJECTED) rejected++;
                else throw new IllegalStateException("Admission burst workflow failed: " + summary.errorMessage());
            }
        }
        return new BurstResult(pool, totalRequests, poolLimit, modelDelay, waitTimeout, probe.peak(), admitted, rejected,
                admission.activeLeases(pool), ledger.countSettledRuns(runIds));
    }

    private static WorkflowSpec burstWorkflow(String pool, int delay) {
        return new WorkflowSpec("lab-admission-burst", "Admission burst", null, 1, List.of(
                DemoWorkflows.node("start", NodeType.START, "Start", 0, 0, Map.of()),
                DemoWorkflows.llm("model", "Model", 1, 0, "Admission lab", delay, 0, Map.of("provider", "mock", "modelPool", pool)),
                DemoWorkflows.node("end", NodeType.END, "End", 2, 0, Map.of("template", "{{nodes.model.output}}"))),
                List.of(DemoWorkflows.edge("start", "model"), DemoWorkflows.edge("model", "end")), Map.of());
    }

    private static int bounded(Integer value, int fallback, int min, int max, String name) {
        int selected = value == null ? fallback : value;
        if (selected < min || selected > max) throw new IllegalArgumentException(name + " must be between " + min + " and " + max);
        return selected;
    }
}
