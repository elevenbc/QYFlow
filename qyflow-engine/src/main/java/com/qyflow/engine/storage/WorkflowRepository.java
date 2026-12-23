package com.qyflow.engine.storage;

import com.qyflow.engine.graph.*;
import com.github.benmanes.caffeine.cache.*;
import com.qyflow.engine.revision.RevisionInvalidated;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;
import java.nio.charset.StandardCharsets;
import java.security.*;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.*;

@Repository
public class WorkflowRepository {
    public record Metadata(String id, String name, String description, int publishedRevision, Instant createdAt, Instant updatedAt) {}
    public record Revision(int revision, String sha256, Instant createdAt) {}
    public record WorkflowDetails(String id, String name, String description, WorkflowSpec draft, int publishedRevision,
                                  List<Revision> revisions, Instant createdAt, Instant updatedAt) {}
    private record Row(Metadata metadata, String json) {}
    private final JdbcTemplate jdbc;
    private final JsonCodec json;
    private final GraphCompiler compiler;
    private final ApplicationEventPublisher events;
    private final Cache<String, CompiledPlan> cache = Caffeine.newBuilder().maximumSize(256).recordStats().build();

    public WorkflowRepository(JdbcTemplate jdbc, JsonCodec json, GraphCompiler compiler, ApplicationEventPublisher events) {
        this.jdbc = jdbc;
        this.json = json;
        this.compiler = compiler;
        this.events = events;
    }

    public List<Metadata> list() {
        return jdbc.query("SELECT * FROM wf_workflow ORDER BY updated_at DESC, id", (rs, i) -> metadata(rs));
    }

    private Metadata metadata(java.sql.ResultSet rs) throws java.sql.SQLException {
        return new Metadata(rs.getString("id"), rs.getString("name"), rs.getString("description"),
                rs.getInt("published_revision"), rs.getTimestamp("created_at").toInstant(), rs.getTimestamp("updated_at").toInstant());
    }

    private Row row(String id, boolean lock) {
        return jdbc.query("SELECT * FROM wf_workflow WHERE id=?" + (lock ? " FOR UPDATE" : ""),
                (rs, i) -> new Row(metadata(rs), rs.getString("draft_json")), id).stream().findFirst()
                .orElseThrow(() -> new NoSuchElementException("Workflow not found: " + id));
    }

    public WorkflowDetails get(String id) {
        Row row = row(id, false);
        Metadata meta = row.metadata();
        List<Revision> revisions = jdbc.query("SELECT revision, sha256, created_at FROM wf_revision WHERE workflow_id=? ORDER BY revision DESC",
                (rs, i) -> new Revision(rs.getInt(1), rs.getString(2), rs.getTimestamp(3).toInstant()), id);
        return new WorkflowDetails(id, meta.name(), meta.description(), json.read(row.json(), WorkflowSpec.class),
                meta.publishedRevision(), revisions, meta.createdAt(), meta.updatedAt());
    }

    @Transactional
    public WorkflowDetails save(WorkflowSpec spec) {
        saveDraft(spec, true);
        events.publishEvent(new RevisionInvalidated(spec.id(), publishedRevision(spec.id())));
        return get(spec.id());
    }

    @Transactional
    public void seedPublished(List<WorkflowSpec> specs) {
        for (WorkflowSpec spec : specs) {
            saveDraft(spec, false);
            publish(spec.id());
        }
    }

    private void saveDraft(WorkflowSpec spec, boolean replaceExisting) {
        if (spec == null || spec.id() == null || !spec.id().matches("[A-Za-z0-9_-]{1,128}")
                || spec.name() == null || spec.name().isBlank() || spec.name().length() > 255 || spec.schemaVersion() < 1) {
            throw new IllegalArgumentException("Workflow requires a valid id, name and schemaVersion");
        }
        compiler.validateSyntax(spec);
        String serialized = json.write(spec);
        Timestamp now = Timestamp.from(Instant.now());
        String insert = """
                INSERT INTO wf_workflow(id,name,description,draft_json,published_revision,created_at,updated_at)
                VALUES(?,?,?,?,0,?,?)
                """;
        if (replaceExisting) insert += """
                ON DUPLICATE KEY UPDATE name=VALUES(name), description=VALUES(description),
                draft_json=VALUES(draft_json), updated_at=VALUES(updated_at)
                """;
        jdbc.update(insert, spec.id(), spec.name(), spec.description(), serialized, now, now);
    }

    @Transactional
    public Revision publish(String id) {
        Row row = row(id, true);
        compiler.compile(json.read(row.json(), WorkflowSpec.class));
        int revision = row.metadata().publishedRevision() + 1;
        String hash = sha256(row.json());
        Instant now = Instant.now();
        jdbc.update("INSERT INTO wf_revision(workflow_id,revision,spec_json,sha256,created_at) VALUES(?,?,?,?,?)",
                id, revision, row.json(), hash, Timestamp.from(now));
        jdbc.update("UPDATE wf_workflow SET published_revision=?, updated_at=? WHERE id=?", revision, Timestamp.from(now), id);
        events.publishEvent(new RevisionInvalidated(id, revision - 1));
        return new Revision(revision, hash, now);
    }

    @Transactional
    public void delete(String id) {
        row(id, true);
        List<Integer> revisions = jdbc.queryForList("SELECT revision FROM wf_revision WHERE workflow_id=?", Integer.class, id);
        jdbc.update("DELETE FROM wf_workflow WHERE id=?", id);
        events.publishEvent(new RevisionInvalidated(id, revisions));
    }

    public int publishedRevision(String id) {
        return jdbc.query("SELECT published_revision FROM wf_workflow WHERE id=?", (rs, i) -> rs.getInt(1), id)
                .stream().findFirst().orElseThrow(() -> new NoSuchElementException("Workflow not found: " + id));
    }

    public String revisionJson(String id, int revision) {
        return jdbc.query("SELECT spec_json FROM wf_revision WHERE workflow_id=? AND revision=?",
                (rs, i) -> rs.getString(1), id, revision).stream().findFirst()
                .orElseThrow(() -> new NoSuchElementException("Revision not found: " + revision));
    }

    public CompiledPlan resolveDraft(String id) {
        String spec = row(id, false).json();
        return cache.get(sha256(spec), key -> compiler.compile(json.read(spec, WorkflowSpec.class)));
    }

    private static String sha256(String value) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException ex) { throw new IllegalStateException(ex); }
    }
}

