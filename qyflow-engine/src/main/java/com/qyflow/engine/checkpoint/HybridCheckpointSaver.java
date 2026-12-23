package com.qyflow.engine.checkpoint;

import com.qyflow.engine.runtime.ClusterRedisProperties;
import com.qyflow.engine.storage.JsonCodec;
import org.bsc.langgraph4j.RunnableConfig;
import org.bsc.langgraph4j.StateGraph;
import org.bsc.langgraph4j.checkpoint.BaseCheckpointSaver;
import org.bsc.langgraph4j.checkpoint.Checkpoint;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.*;

/** The database owns the immutable history. Redis is a best-effort, incremental latest-state index. */
@Component
public class HybridCheckpointSaver implements BaseCheckpointSaver {
    private static final Logger log = LoggerFactory.getLogger(HybridCheckpointSaver.class);
    private static final Duration TTL = Duration.ofHours(24);
    private final JdbcTemplate jdbc;
    private final JsonCodec json;
    private final StringRedisTemplate redis;
    private final Object[] locks = new Object[64];

    @Autowired
    public HybridCheckpointSaver(JdbcTemplate jdbc, JsonCodec json, ClusterRedisProperties properties,
                                 ObjectProvider<StringRedisTemplate> redis) {
        this(jdbc, json, properties.enabled() ? redis.getIfAvailable() : null);
    }

    public HybridCheckpointSaver(JdbcTemplate jdbc, JsonCodec json, StringRedisTemplate redis) {
        this.jdbc = jdbc;
        this.json = json;
        this.redis = redis;
        Arrays.setAll(locks, i -> new Object());
    }

    private String thread(RunnableConfig config) { return config.threadId().orElse(THREAD_ID_DEFAULT); }

    @Override public Collection<Checkpoint> list(RunnableConfig config) {
        return listStored(config).stream().map(StoredCheckpoint::checkpoint).toList();
    }

    record StoredCheckpoint(Checkpoint checkpoint, int step, String parentCheckpointId, Instant createdAt) {}

    List<StoredCheckpoint> listStored(RunnableConfig config) {
        return jdbc.query("SELECT * FROM wf_run_checkpoint WHERE run_id=? ORDER BY step DESC",
                this::read, thread(config));
    }

    @Override public Optional<Checkpoint> get(RunnableConfig config) {
        return getStored(config).map(StoredCheckpoint::checkpoint);
    }

    Optional<StoredCheckpoint> getStored(RunnableConfig config) {
        return (config.checkPointId().isPresent()
                ? jdbc.query("SELECT * FROM wf_run_checkpoint WHERE run_id=? AND checkpoint_id=?",
                        this::read, thread(config), config.checkPointId().get())
                : jdbc.query("SELECT * FROM wf_run_checkpoint WHERE run_id=? ORDER BY step DESC LIMIT 1",
                        this::read, thread(config))).stream().findFirst();
    }

    private record Head(String id, int step) {}

    @Override public RunnableConfig put(RunnableConfig config, Checkpoint checkpoint) {
        String runId = thread(config);
        synchronized (locks[Math.floorMod(runId.hashCode(), locks.length)]) {
            Map<String, Object> state = checkpoint.getState();
            Head head = jdbc.query("SELECT checkpoint_id, step FROM wf_run_checkpoint WHERE run_id=? ORDER BY step DESC LIMIT 1",
                    (rs, index) -> new Head(rs.getString(1), rs.getInt(2)), runId).stream().findFirst().orElse(null);
            int step = head == null ? 1 : head.step() + 1;
            String parent = head == null ? (String) state.get("resumedFromCheckpointId") : head.id();
            String workflowId = Objects.toString(state.get("workflowId"), runId);
            int revision = ((Number) state.getOrDefault("revision", 0)).intValue();
            String status = Objects.toString(state.get("status"), "RUNNING");
            Map<String, Object> remainder = new LinkedHashMap<>(state);
            Object inputs = remainder.remove("inputs");
            Object nodes = remainder.remove("nodes");
            Object edges = remainder.remove("edges");
            Map<String, Object> resume = new LinkedHashMap<>();
            if (remainder.containsKey("pendingResume")) resume.put("pendingResume", remainder.remove("pendingResume"));
            resume.put("state", remainder);
            resume.put("nextNodeId", checkpoint.getNextNodeId());
            resume.put("fields", state.keySet().stream().filter(Set.of("inputs", "nodes", "edges")::contains).toList());
            Instant createdAt = Instant.now();
            jdbc.update("""
                    INSERT INTO wf_run_checkpoint(checkpoint_id,run_id,step,parent_checkpoint_id,workflow_id,revision,
                    cursor_node_id,status,inputs_json,nodes_json,edges_json,pending_resume_json,created_at)
                    VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)
                    """, checkpoint.getId(), runId, step, parent, workflowId, revision,
                    StateGraph.END.equals(checkpoint.getNodeId()) ? null : checkpoint.getNodeId(), status,
                    json.write(inputs == null ? Map.of() : inputs), json.write(nodes == null ? Map.of() : nodes),
                    json.write(edges == null ? Map.of() : edges), json.write(resume), Timestamp.from(createdAt));
            cache(runId, checkpoint, nodes, step, status, parent, createdAt);
            return config.withCheckPointId(checkpoint.getId());
        }
    }

    private void cache(String runId, Checkpoint checkpoint, Object nodes, int step, String status,
                       String parent, Instant createdAt) {
        if (redis == null) return;
        String prefix = "qyflow:ckpt:v1:" + runId + ":";
        try {
            String cursor = checkpoint.getNodeId();
            if ("RUNNING".equals(status) && cursor != null && nodes instanceof Map<?, ?> records && records.containsKey(cursor)) {
                redis.opsForHash().put(prefix + "nodes", cursor, json.write(records.get(cursor)));
            }
            redis.expire(prefix + "nodes", TTL);
            Map<String, String> meta = Map.of("checkpointId", checkpoint.getId(), "step", Integer.toString(step),
                    "status", status, "parentCheckpointId", Objects.toString(parent, ""),
                    "cursorNodeId", Objects.toString(cursor, ""), "createdAt", createdAt.toString());
            redis.opsForHash().putAll(prefix + "meta", meta);
            redis.expire(prefix + "meta", TTL);
        } catch (RuntimeException ex) {
            log.debug("Checkpoint Redis cache unavailable for {}", runId, ex);
        }
    }

    @SuppressWarnings("unchecked")
    private StoredCheckpoint read(ResultSet rs, int index) throws SQLException {
        Map<String, Object> resume = json.read(rs.getString("pending_resume_json"), Map.class);
        Map<String, Object> state = new LinkedHashMap<>((Map<String, Object>) resume.get("state"));
        for (String field : (List<String>) resume.get("fields")) {
            state.put(field, json.read(rs.getString(field + "_json"), Object.class));
        }
        if (resume.containsKey("pendingResume")) state.put("pendingResume", resume.get("pendingResume"));
        Checkpoint checkpoint = Checkpoint.builder().id(rs.getString("checkpoint_id"))
                .nodeId(Objects.toString(rs.getString("cursor_node_id"), StateGraph.END))
                .nextNodeId((String) resume.get("nextNodeId")).state(state).build();
        return new StoredCheckpoint(checkpoint, rs.getInt("step"), rs.getString("parent_checkpoint_id"),
                rs.getTimestamp("created_at").toInstant());
    }

    @Override public Tag release(RunnableConfig config) {
        // Releasing a graph thread must preserve the durable audit chain for future forks.
        return new Tag(thread(config), list(config));
    }
}
