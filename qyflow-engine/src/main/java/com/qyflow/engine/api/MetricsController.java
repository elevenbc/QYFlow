package com.qyflow.engine.api;

import com.qyflow.engine.runtime.*;
import com.qyflow.engine.scheduler.DagScheduler;
import com.qyflow.engine.storage.WorkflowRepository;
import org.springframework.web.bind.annotation.*;
import java.util.Map;

@RestController
@RequestMapping("/api/v1/metrics")
public class MetricsController {
    private final EngineExecutors pools;
    private final RunService runs;
    private final WorkflowRepository workflows;
    private final DagScheduler scheduler;
    public MetricsController(EngineExecutors pools, RunService runs, WorkflowRepository workflows, DagScheduler scheduler) {
        this.pools = pools;
        this.runs = runs;
        this.workflows = workflows;
        this.scheduler = scheduler;
    }
    @GetMapping("/overview")
    public Map<String, Object> overview() {
        return Map.of("pools", pools.overview(), "activeRuns", runs.activeCount(), "cache", workflows.cacheMetrics(),
                "scheduler", scheduler.counters());
    }
}

