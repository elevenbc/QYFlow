package com.qyflow.engine.checkpoint;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.qyflow.engine.runtime.*;
import com.qyflow.engine.scheduler.EdgeState;
import org.bsc.langgraph4j.RunnableConfig;
import org.bsc.langgraph4j.StateGraph;
import org.bsc.langgraph4j.checkpoint.Checkpoint;
import org.springframework.stereotype.Service;
import java.util.*;

@Service
public class CheckpointService {
    private final HybridCheckpointSaver saver;
    private final ObjectMapper mapper;

    public CheckpointService(HybridCheckpointSaver saver, ObjectMapper mapper) {
        this.saver = saver;
        this.mapper = mapper;
    }

    public String commit(RunState state, Map<String, EdgeState> edges, String cursor, String status, int concurrency) {
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("workflowId", state.workflowId());
        data.put("revision", state.revision());
        data.put("tenantId", state.tenantId());
        data.put("maxConcurrency", concurrency);
        data.put("status", status);
        data.put("inputs", state.inputs());
        data.put("nodes", state.outputs());
        data.put("edges", edges);
        data.put("parentRunId", state.parentRunId());
        data.put("resumedFromCheckpointId", state.resumedFromCheckpointId());
        Map<String, Object> pending = new LinkedHashMap<>();
        if (state.resumeCheckpoint() != null) pending.putAll(state.resumeCheckpoint().pendingResume());
        state.outputs().forEach((id, record) -> {
            if (record.status() == NodeStatus.FAILED && record.outputs().containsKey("resumeState")) {
                pending.put(id, record.outputs().get("resumeState"));
            } else if (record.status() != NodeStatus.FAILED) pending.remove(id);
        });
        data.put("pendingResume", pending);
        Checkpoint checkpoint = Checkpoint.builder().nodeId(cursor == null ? StateGraph.END : cursor)
                .nextNodeId("RUNNING".equals(status) ? "" : StateGraph.END).state(data).build();
        return saver.put(config(state.runId(), null), checkpoint).checkPointId().orElseThrow();
    }

    public List<CheckpointSummary> list(String runId) {
        return saver.listStored(config(runId, null)).stream().map(this::summary)
                .sorted(Comparator.comparingInt(CheckpointSummary::step)).toList();
    }

    public CheckpointSnapshot load(String runId, String checkpointId) {
        var stored = saver.getStored(config(runId, checkpointId))
                .orElseThrow(() -> new NoSuchElementException("Checkpoint not found for run: " + runId));
        Map<String, Object> data = stored.checkpoint().getState();
        return new CheckpointSnapshot(summary(stored), runId, (String) data.get("tenantId"),
                ((Number) data.get("maxConcurrency")).intValue(),
                mapper.convertValue(data.get("inputs"), new TypeReference<>() {}),
                mapper.convertValue(data.get("nodes"), new TypeReference<>() {}),
                mapper.convertValue(data.get("edges"), new TypeReference<>() {}),
                mapper.convertValue(data.get("pendingResume"), new TypeReference<>() {}),
                (String) data.get("parentRunId"), (String) data.get("resumedFromCheckpointId"));
    }

    private CheckpointSummary summary(HybridCheckpointSaver.StoredCheckpoint stored) {
        Checkpoint checkpoint = stored.checkpoint();
        Map<String, Object> data = checkpoint.getState();
        Map<String, NodeExecutionRecord> nodes = mapper.convertValue(data.get("nodes"), new TypeReference<>() {});
        int completed = (int) nodes.values().stream().filter(record -> record.status() != NodeStatus.FAILED).count();
        return new CheckpointSummary(checkpoint.getId(), stored.parentCheckpointId(),
                stored.step(), (String) data.get("workflowId"), ((Number) data.get("revision")).intValue(),
                StateGraph.END.equals(checkpoint.getNodeId()) ? null : checkpoint.getNodeId(),
                (String) data.get("status"), completed, stored.createdAt());
    }

    private RunnableConfig config(String runId, String checkpointId) {
        return RunnableConfig.builder().threadId(runId).checkPointId(checkpointId).build();
    }
}
