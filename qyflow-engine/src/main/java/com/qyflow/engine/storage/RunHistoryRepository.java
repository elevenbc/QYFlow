package com.qyflow.engine.storage;

import com.qyflow.engine.runtime.*;
import com.qyflow.engine.scheduler.EdgeState;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import java.sql.*;
import java.util.*;

@Repository
public class RunHistoryRepository {
    public record Timeline(List<NodeExecutionRecord> timeline, Map<String, EdgeState> edgeStates,
                           String parentRunId, String resumedFromCheckpointId, Set<String> replayedNodeIds) {}
    private final JdbcTemplate jdbc;
    private final JsonCodec json;
    public RunHistoryRepository(JdbcTemplate jdbc, JsonCodec json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    public void save(RunSummary run) {
        jdbc.update("""
                INSERT INTO wf_run_history(run_id,workflow_id,revision,tenant_id,execution_mode,max_concurrency,status,
                ttft_ms,duration_ms,total_prompt_tokens,total_completion_tokens,timeline_json,output_text,error_message,created_at,finished_at)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """, run.runId(), run.workflowId(), run.revision(), run.tenantId(), run.executionMode(), run.maxConcurrency(),
                run.status().name(), run.ttftMs(), run.durationMs(), run.totalPromptTokens(), run.totalCompletionTokens(),
                json.write(new Timeline(run.timeline(), run.edgeStates(), run.parentRunId(),
                        run.resumedFromCheckpointId(), run.replayedNodeIds())), run.outputText(), run.errorMessage(),
                Timestamp.from(run.createdAt()), Timestamp.from(run.finishedAt()));
    }

    public List<RunSummary> list(int limit) {
        return jdbc.query("SELECT * FROM wf_run_history ORDER BY created_at DESC, run_id LIMIT ?", this::read, limit);
    }

    public boolean exists(String runId) {
        return !jdbc.queryForList("SELECT run_id FROM wf_run_history WHERE run_id=?", String.class, runId).isEmpty();
    }

    public RunSummary get(String runId) {
        return jdbc.query("SELECT * FROM wf_run_history WHERE run_id=?", this::read, runId).stream().findFirst()
                .orElseThrow(() -> new NoSuchElementException("Run not found: " + runId));
    }

    private RunSummary read(ResultSet rs, int index) throws SQLException {
        Timeline timeline = json.read(rs.getString("timeline_json"), Timeline.class);
        return new RunSummary(rs.getString("run_id"), rs.getString("workflow_id"), rs.getInt("revision"),
                rs.getString("tenant_id"), rs.getString("execution_mode"), rs.getInt("max_concurrency"),
                RunStatus.valueOf(rs.getString("status")), rs.getObject("ttft_ms", Long.class), rs.getLong("duration_ms"),
                rs.getLong("total_prompt_tokens"), rs.getLong("total_completion_tokens"), timeline.timeline(),
                rs.getString("output_text"), rs.getString("error_message"), rs.getTimestamp("created_at").toInstant(),
                rs.getTimestamp("finished_at").toInstant(), timeline.edgeStates(), timeline.parentRunId(),
                timeline.resumedFromCheckpointId(), timeline.replayedNodeIds());
    }
}

