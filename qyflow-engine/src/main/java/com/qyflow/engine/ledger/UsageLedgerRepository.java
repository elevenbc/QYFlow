package com.qyflow.engine.ledger;

import com.qyflow.engine.runtime.TokenUsage;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;

@Repository
public class UsageLedgerRepository {
    public enum Status { IN_FLIGHT, SETTLED, RELEASED, PENDING_RECONCILE }

    public record Row(String callId, String runId, String workflowId, String nodeId, String tenantId, String modelPool,
                      String modelName, String billingPeriod, Status status, long promptTokens, long completionTokens,
                      long totalTokens, long latencyMs, String errorCode, Instant createdAt, Instant updatedAt) {}

    public record Overview(Map<Status, Long> counts, long totalTokensSettled) {}

    private final JdbcTemplate jdbc;

    public UsageLedgerRepository(JdbcTemplate jdbc) { this.jdbc = jdbc; }

    boolean reserve(String callId, String runId, String workflowId, String nodeId, String tenantId, String modelPool,
                    String modelName, String billingPeriod, Instant now) {
        try {
            jdbc.update("""
                    INSERT INTO wf_usage_ledger(call_id,run_id,workflow_id,node_id,tenant_id,model_pool,model_name,
                                                billing_period,status,created_at,updated_at)
                    VALUES(?,?,?,?,?,?,?,?,'IN_FLIGHT',?,?)
                    """, callId, runId, workflowId, nodeId, tenantId, modelPool, modelName, billingPeriod,
                    Timestamp.from(now), Timestamp.from(now));
            return true;
        } catch (DuplicateKeyException ex) {
            return false;
        }
    }

    void finish(String callId, Status status, TokenUsage usage, long latencyMs, String errorCode, Instant now) {
        jdbc.update("""
                UPDATE wf_usage_ledger SET status=?, prompt_tokens=?, completion_tokens=?, total_tokens=?,
                                           latency_ms=?, error_code=?, updated_at=?
                WHERE call_id=? AND status='IN_FLIGHT'
                """, status.name(), usage.promptTokens(), usage.completionTokens(), usage.totalTokens(),
                latencyMs, errorCode, Timestamp.from(now), callId);
    }

    public List<Row> recent(int limit, Status status, String tenantId, String modelPool) {
        StringBuilder sql = new StringBuilder("SELECT * FROM wf_usage_ledger WHERE 1=1");
        List<Object> args = new ArrayList<>();
        if (status != null) {
            sql.append(" AND status=?");
            args.add(status.name());
        }
        if (tenantId != null && !tenantId.isBlank()) {
            sql.append(" AND tenant_id=?");
            args.add(tenantId);
        }
        if (modelPool != null && !modelPool.isBlank()) {
            sql.append(" AND model_pool=?");
            args.add(modelPool);
        }
        sql.append(" ORDER BY created_at DESC, call_id DESC LIMIT ?");
        args.add(limit);
        return jdbc.query(sql.toString(), this::read, args.toArray());
    }

    public Overview overview() {
        Map<Status, Long> counts = new EnumMap<>(Status.class);
        for (Status status : Status.values()) counts.put(status, 0L);
        long total = 0;
        for (var group : jdbc.query("""
                SELECT status, COUNT(*) AS row_count, SUM(total_tokens) AS tokens FROM wf_usage_ledger GROUP BY status
                """, (rs, row) -> new Group(Status.valueOf(rs.getString("status")),
                rs.getLong("row_count"), rs.getLong("tokens")))) {
            counts.put(group.status(), group.count());
            if (group.status() == Status.SETTLED) total = group.tokens();
        }
        return new Overview(Map.copyOf(counts), total);
    }

    public int countSettledRuns(List<String> runIds) {
        if (runIds.isEmpty()) return 0;
        String placeholders = String.join(",", Collections.nCopies(runIds.size(), "?"));
        return jdbc.queryForObject("SELECT COUNT(*) FROM wf_usage_ledger WHERE status='SETTLED' AND run_id IN ("
                + placeholders + ")", Integer.class, runIds.toArray());
    }

    private record Group(Status status, long count, long tokens) {}

    private Row read(ResultSet rs, int index) throws SQLException {
        return new Row(rs.getString("call_id"), rs.getString("run_id"), rs.getString("workflow_id"),
                rs.getString("node_id"), rs.getString("tenant_id"), rs.getString("model_pool"), rs.getString("model_name"),
                rs.getString("billing_period"), Status.valueOf(rs.getString("status")), rs.getLong("prompt_tokens"),
                rs.getLong("completion_tokens"), rs.getLong("total_tokens"), rs.getLong("latency_ms"),
                rs.getString("error_code"), rs.getTimestamp("created_at").toInstant(), rs.getTimestamp("updated_at").toInstant());
    }
}
