package com.qyflow.engine.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.qyflow.engine.checkpoint.CheckpointSummary;
import com.qyflow.engine.runtime.*;
import com.qyflow.engine.storage.RunHistoryRepository;
import com.qyflow.engine.streaming.BoundedSseChannel;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import java.util.*;

@RestController
@RequestMapping("/api/v1/runs")
public class RunController {
    static final String CHANNEL_ATTRIBUTE = RunController.class.getName() + ".channel";
    private final RunService runs;
    private final RunHistoryRepository history;
    private final EngineExecutors pools;
    private final EngineProperties properties;
    private final ObjectMapper mapper;

    public RunController(RunService runs, RunHistoryRepository history, EngineExecutors pools,
                         EngineProperties properties, ObjectMapper mapper) {
        this.runs = runs;
        this.history = history;
        this.pools = pools;
        this.properties = properties;
        this.mapper = mapper;
    }

    @PostMapping(value = "/stream")
    public ResponseEntity<SseEmitter> stream(@RequestBody RunRequest request, HttpServletRequest servletRequest) {
        return streamPrepared(runs.prepare(request), servletRequest);
    }

    @GetMapping("/{runId}/checkpoints")
    public List<CheckpointSummary> checkpoints(@PathVariable String runId) { return runs.checkpoints(runId); }

    @PostMapping("/{runId}/resume")
    public ResponseEntity<SseEmitter> resume(@PathVariable String runId, @RequestBody ResumeRequest request,
                                             HttpServletRequest servletRequest) {
        return streamPrepared(runs.resume(runId, request), servletRequest);
    }

    private ResponseEntity<SseEmitter> streamPrepared(RunService.Prepared prepared, HttpServletRequest servletRequest) {
        RunState state = runs.newState(prepared);
        SseEmitter emitter = new SseEmitter(0L);
        BoundedSseChannel channel = new BoundedSseChannel(mapper, pools.writerExecutor, BoundedSseChannel.emitterWriter(emitter),
                properties.maxFrames(), properties.maxBytes(), state::cancel, false);
        emitter.onCompletion(channel::clientDisconnected);
        emitter.onTimeout(channel::clientDisconnected);
        emitter.onError(error -> channel.clientDisconnected());
        // Admission is synchronous. Spring opens the SSE response only after successful submission.
        runs.submit(prepared, state, prepared.concurrency(), channel, channel::finish);
        servletRequest.setAttribute(CHANNEL_ATTRIBUTE, channel);
        var response = ResponseEntity.ok().header("X-Run-Id", state.runId()).header("Cache-Control", "no-cache");
        if (state.parentRunId() != null) response.header("X-Parent-Run-Id", state.parentRunId())
                .header("X-Resumed-From-Checkpoint-Id", state.resumedFromCheckpointId());
        return response.contentType(MediaType.TEXT_EVENT_STREAM).body(emitter);
    }

    @PostMapping("/{runId}/cancel")
    public Map<String, Object> cancel(@PathVariable String runId) {
        return Map.of("runId", runId, "cancelled", runs.cancel(runId));
    }
    @GetMapping
    public List<RunSummary> list(@RequestParam(defaultValue = "50") int limit) { return history.list(Math.max(1, Math.min(200, limit))); }
    @GetMapping("/{runId}")
    public Object get(@PathVariable String runId) { return runs.get(runId); }
}

