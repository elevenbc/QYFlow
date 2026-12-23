package com.qyflow.engine.api;

import com.qyflow.engine.runtime.*;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/v1/lab")
public class LabController {
    public record Comparison(RunSummary serial, RunSummary parallel, double speedup) {}
    private final RunService runs;
    public LabController(RunService runs) { this.runs = runs; }
    @PostMapping("/compare")
    public Comparison compare(@RequestBody RunRequest request) throws Exception {
        var prepared = runs.prepare(request);
        if (prepared.concurrency() < 2) throw new IllegalArgumentException("Comparison requires parallel concurrency of at least 2");
        RunSummary serial = runs.execute(prepared, 1);
        RunSummary parallel = runs.execute(prepared, prepared.concurrency());
        return new Comparison(serial, parallel, (double) serial.durationMs() / Math.max(1, parallel.durationMs()));
    }
}

