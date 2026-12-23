package com.qyflow.engine.api;

import com.fasterxml.jackson.databind.*;
import com.qyflow.engine.checkpoint.HybridCheckpointSaver;
import com.qyflow.engine.graph.*;
import com.qyflow.engine.storage.JsonCodec;
import com.sun.net.httpserver.HttpServer;
import org.bsc.langgraph4j.RunnableConfig;
import org.bsc.langgraph4j.checkpoint.BaseCheckpointSaver;
import org.bsc.langgraph4j.checkpoint.Checkpoint;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import java.net.*;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import static com.qyflow.engine.storage.DemoWorkflows.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "spring.datasource.url=jdbc:h2:mem:checkpoint-test;MODE=MySQL;DB_CLOSE_DELAY=-1;DATABASE_TO_LOWER=TRUE",
        "qyflow.engine.allow-loopback-tools=true", "qyflow.engine.model-endpoint=mock://local"})
@ActiveProfiles("h2")
class CheckpointAndResumeTest {
    @LocalServerPort int port;
    @Autowired ObjectMapper mapper;
    @Autowired JdbcTemplate jdbc;
    @Autowired JsonCodec codec;
    private final HttpClient client = HttpClient.newHttpClient();

    @Test void realSpiPersistsImmutableChainAndOnlyCachesDirtyNodes() throws Exception {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        @SuppressWarnings("unchecked")
        HashOperations<String, Object, Object> hash = mock(HashOperations.class);
        when(redis.opsForHash()).thenReturn(hash);
        BaseCheckpointSaver saver = new HybridCheckpointSaver(jdbc, codec, redis);
        String run = UUID.randomUUID().toString();
        RunnableConfig config = RunnableConfig.builder().threadId(run).build();
        Map<String, Object> a = Map.of("status", "SUCCEEDED", "output", "a");
        Map<String, Object> b = Map.of("status", "SUCCEEDED", "output", "b");
        Checkpoint first = Checkpoint.builder().nodeId("a").nextNodeId("b")
                .state(Map.of("inputs", Map.of("x", 1), "nodes", Map.of("a", a), "workflowId", "spi")).build();
        Checkpoint second = Checkpoint.builder().nodeId("b").nextNodeId("end")
                .state(Map.of("inputs", Map.of("x", 1), "nodes", Map.of("a", a, "b", b), "workflowId", "spi")).build();
        RunnableConfig selected = saver.put(config, first);
        assertThat(selected.checkPointId()).contains(first.getId());
        saver.put(config, second);
        assertThat(saver.get(config).orElseThrow().getId()).isEqualTo(second.getId());
        assertThat(saver.get(selected).orElseThrow().getState()).isEqualTo(first.getState());
        assertThat(saver.get(selected).orElseThrow().getNextNodeId()).isEqualTo("b");
        assertThat(saver.list(config)).extracting(Checkpoint::getId).containsExactly(second.getId(), first.getId());
        assertThat(jdbc.queryForObject("SELECT parent_checkpoint_id FROM wf_run_checkpoint WHERE checkpoint_id=?",
                String.class, second.getId())).isEqualTo(first.getId());
        String prefix = "qyflow:ckpt:v1:" + run + ":";
        verify(hash).put(prefix + "nodes", "a", codec.write(a));
        verify(hash).put(prefix + "nodes", "b", codec.write(b));
        verify(hash, times(2)).put(eq(prefix + "nodes"), any(), any());
        verify(hash, times(2)).putAll(eq(prefix + "meta"), anyMap());
        verify(redis, times(2)).expire(prefix + "nodes", Duration.ofHours(24));
        verify(redis, times(2)).expire(prefix + "meta", Duration.ofHours(24));
        assertThat(saver.release(config).checkpoints()).hasSize(2);
        assertThat(saver.list(config)).hasSize(2);

        doThrow(new IllegalStateException("Redis offline")).when(hash).put(eq(prefix + "nodes"), eq("c"), any());
        Checkpoint third = Checkpoint.builder().nodeId("c").nextNodeId("end").state(Map.of("nodes", Map.of("c", b))).build();
        saver.put(config, third);
        assertThat(saver.get(config).orElseThrow().getId()).isEqualTo(third.getId());
    }

    @Test void failureResumeReusesCommittedSideEffectAndExactRevision() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        HttpServer tool = countingServer(calls);
        try {
            String id = "checkpoint-failure";
            publish(sideEffectWorkflow(id, tool, "{{nodes.b.output}}"));
            Stream original = stream("/api/v1/runs/stream", Map.of("workflowId", id, "inputs", Map.of("topic", "old", "failA", true)));
            assertThat(original.terminal().path("type").asText()).isEqualTo("run_error");
            assertThat(original.summary().path("status").asText()).isEqualTo("FAILED");
            assertThat(calls.get()).isEqualTo(1);
            JsonNode chain = checkpoints(original.id());
            assertThat(chain.findValuesAsText("cursorNodeId")).contains("start", "a", "b");
            assertThat(chain.get(chain.size() - 1).path("status").asText()).isEqualTo("FAILED");
            assertChain(chain);

            publish(sideEffectWorkflow(id, tool, "revision two"));
            Stream resumed = stream("/api/v1/runs/" + original.id() + "/resume", Map.of("patchInputs", Map.of("failA", false)));
            assertThat(resumed.id()).isNotEqualTo(original.id());
            assertThat(resumed.events().getFirst().path("payload").path("parentRunId").asText()).isEqualTo(original.id());
            assertThat(resumed.events().getFirst().path("payload").path("resumedFromCheckpointId").asText())
                    .isEqualTo(chain.get(chain.size() - 1).path("checkpointId").asText());
            assertThat(replayed(resumed)).containsExactly("start", "a");
            assertThat(resumed.events()).noneMatch(e -> e.path("nodeId").asText().equals("a") && e.path("type").asText().equals("node_start"));
            assertThat(resumed.summary().path("status").asText()).isEqualTo("SUCCEEDED");
            assertThat(resumed.summary().path("revision").asInt()).isEqualTo(1);
            assertThat(resumed.summary().path("outputText").asText()).contains("old");
            assertThat(calls.get()).isEqualTo(1);
            JsonNode childChain = checkpoints(resumed.id());
            assertThat(childChain.get(0).path("parentCheckpointId").asText()).isEqualTo(chain.get(chain.size() - 1).path("checkpointId").asText());
            assertChain(childChain);
            JsonNode history = json("GET", "/api/v1/runs/" + resumed.id(), null);
            assertThat(history.path("parentRunId").asText()).isEqualTo(original.id());
            assertThat(history.path("replayedNodeIds").toString()).contains("\"a\"");
        } finally { tool.stop(0); }
    }

    @Test void timeTravelFromEarlierCheckpointReplaysPrefixAndBranchesWithNewInputs() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        HttpServer tool = countingServer(calls);
        try {
            String id = "checkpoint-travel";
            publish(sideEffectWorkflow(id, tool, "{{nodes.b.output}}"));
            Stream original = stream("/api/v1/runs/stream", Map.of("workflowId", id, "inputs", Map.of("topic", "first")));
            assertThat(original.summary().path("status").asText()).isEqualTo("SUCCEEDED");
            JsonNode chain = checkpoints(original.id());
            JsonNode target = chain.get(1);
            assertThat(target.path("cursorNodeId").asText()).isEqualTo("a");
            Stream branched = stream("/api/v1/runs/" + original.id() + "/resume",
                    Map.of("checkpointId", target.path("checkpointId").asText(), "patchInputs", Map.of("topic", "branched"), "forkNewRun", true));
            assertThat(replayed(branched)).containsExactly("start", "a");
            assertThat(branched.summary().path("status").asText()).isEqualTo("SUCCEEDED");
            assertThat(branched.summary().path("outputText").asText()).contains("branched").doesNotContain("first");
            assertThat(calls.get()).isEqualTo(1);
            assertThat(checkpoints(branched.id()).get(0).path("parentCheckpointId").asText()).isEqualTo(target.path("checkpointId").asText());
        } finally { tool.stop(0); }
    }

    @Test void approvalPausesAndRestoresExactToolIndex() throws Exception {
        String id = "checkpoint-hitl";
        Map<String, Object> prior = Map.of("step", 1, "thoughtSummary", "Prior search", "tool", "search",
                "args", Map.of(), "observation", "already committed evidence");
        WorkflowSpec spec = new WorkflowSpec(id, id, "", 1, List.of(
                node("start", NodeType.START, "Start", 0, 0, Map.of()),
                node("agent", NodeType.AGENT_GRAPH, "Agent", 200, 0, Map.of("requireApproval", true,
                        "tools", List.of("search", "risk_check"), "resumeState",
                        Map.of("nextStep", 2, "toolCalls", 1, "nextTool", 1, "trace", List.of(prior)))),
                llm("sibling", "Sibling", 200, 150, "{{inputs.topic}}", 150, 1200, Map.of()),
                node("end", NodeType.END, "End", 400, 0, Map.of("template", "{{nodes.agent.output}}"))
        ), List.of(edge("start", "agent"), edge("start", "sibling"), edge("agent", "end"), edge("sibling", "end")), Map.of());
        publish(spec);
        Stream paused = stream("/api/v1/runs/stream", Map.of("workflowId", id, "inputs", Map.of("topic", "approval")));
        assertThat(paused.terminal().path("type").asText()).isEqualTo("run_paused");
        assertThat(paused.terminal().path("payload").path("pausedNodeId").asText()).isEqualTo("agent");
        assertThat(paused.summary().path("status").asText()).isEqualTo("PAUSED");
        JsonNode agent = record(paused, "agent");
        assertThat(agent.path("errorCode").asText()).isEqualTo("APPROVAL_REQUIRED");
        assertThat(agent.path("outputs").path("resumeState").path("nextTool").asInt()).isEqualTo(1);
        JsonNode chain = checkpoints(paused.id());
        JsonNode last = chain.get(chain.size() - 1);
        assertThat(last.path("status").asText()).isEqualTo("PAUSED");
        assertThat(last.path("checkpointId").asText()).isEqualTo(paused.terminal().path("payload").path("checkpointId").asText());
        assertThat(jdbc.queryForObject("SELECT pending_resume_json FROM wf_run_checkpoint WHERE checkpoint_id=?",
                String.class, last.path("checkpointId").asText())).contains("nextTool", "already committed evidence");
        assertThat(json("GET", "/api/v1/runs/" + paused.id(), null).path("status").asText()).isEqualTo("PAUSED");
        Stream resumed = stream("/api/v1/runs/" + paused.id() + "/resume", Map.of("patchInputs", Map.of("approved", true)));
        assertThat(resumed.summary().path("status").asText()).isEqualTo("SUCCEEDED");
        assertThat(replayed(resumed)).contains("start").doesNotContain("agent", "sibling");
        JsonNode trace = record(resumed, "agent").path("trace");
        assertThat(trace.size()).isEqualTo(3);
        assertThat(trace.get(0).path("observation").asText()).isEqualTo("already committed evidence");
        assertThat(trace.get(1).path("tool").asText()).isEqualTo("risk_check");
        assertThat(record(resumed, "sibling").path("status").asText()).isEqualTo("SUCCEEDED");
    }

    @Test void resumeRestoresSkippedBranchesAndTheirJoinEdges() throws Exception {
        String id = "checkpoint-skipped";
        WorkflowSpec spec = new WorkflowSpec(id, id, "", 1, List.of(
                node("start", NodeType.START, "Start", 0, 0, Map.of()),
                node("gate", NodeType.CONDITION, "Gate", 200, 0, Map.of("left", "{{inputs.route}}", "operator", "equals", "right", true)),
                llm("a", "Selected", 400, 0, "selected", 1, 1, Map.of()),
                llm("b", "Skipped", 400, 150, "skipped", 1, 1, Map.of()),
                llm("join", "Join", 600, 0, "{{nodes.a.output}}", 1, 1, Map.of("failWhen", "{{inputs.failA}}")),
                node("end", NodeType.END, "End", 800, 0, Map.of("template", "{{nodes.join.output}}"))
        ), List.of(edge("start", "gate"), new EdgeSpec("gate-a", "gate", "a", EdgeKind.TRUE_BRANCH, null),
                new EdgeSpec("gate-b", "gate", "b", EdgeKind.FALSE_BRANCH, null), edge("a", "join"),
                edge("b", "join"), edge("join", "end")), Map.of());
        publish(spec);
        Stream failed = stream("/api/v1/runs/stream", Map.of("workflowId", id, "inputs", Map.of("route", true, "failA", true)));
        assertThat(record(failed, "b").path("status").asText()).isEqualTo("SKIPPED");
        Stream resumed = stream("/api/v1/runs/" + failed.id() + "/resume", Map.of("patchInputs", Map.of("failA", false)));
        assertThat(resumed.summary().path("status").asText()).isEqualTo("SUCCEEDED");
        assertThat(replayed(resumed)).containsExactlyInAnyOrder("start", "gate", "a", "b");
        assertThat(resumed.summary().path("edgeStates").path("b-join").asText()).isEqualTo("SKIPPED");
        assertThat(resumed.summary().path("edgeStates").path("a-join").asText()).isEqualTo("TAKEN");
        assertThat(resumed.events().stream().filter(event -> event.path("nodeId").asText().equals("join")
                && event.path("type").asText().equals("node_start")).count()).isEqualTo(1);
    }

    private HttpServer countingServer(AtomicInteger calls) throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/side-effect", exchange -> {
            try (exchange) {
                calls.incrementAndGet();
                byte[] bytes = "committed".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, bytes.length);
                exchange.getResponseBody().write(bytes);
            }
        });
        server.start();
        return server;
    }

    private WorkflowSpec sideEffectWorkflow(String id, HttpServer tool, String endTemplate) {
        return new WorkflowSpec(id, id, "", 1, List.of(
                node("start", NodeType.START, "Start", 0, 0, Map.of()),
                node("a", NodeType.HTTP_TOOL, "Side effect", 200, 0, Map.of("method", "POST",
                        "url", "http://127.0.0.1:" + tool.getAddress().getPort() + "/side-effect")),
                llm("b", "Failure point", 400, 0, "{{inputs.topic}}", 1, 1, Map.of("failWhen", "{{inputs.failA}}")),
                node("end", NodeType.END, "End", 600, 0, Map.of("template", endTemplate))
        ), List.of(edge("start", "a"), edge("a", "b"), edge("b", "end")), Map.of());
    }

    private void publish(WorkflowSpec spec) throws Exception {
        json("POST", "/api/v1/workflows", spec);
        json("POST", "/api/v1/workflows/" + spec.id() + "/publish", null);
    }
    private JsonNode checkpoints(String id) throws Exception { return json("GET", "/api/v1/runs/" + id + "/checkpoints", null); }
    private void assertChain(JsonNode chain) {
        for (int i = 0; i < chain.size(); i++) {
            assertThat(chain.get(i).path("step").asInt()).isEqualTo(i + 1);
            if (i > 0) assertThat(chain.get(i).path("parentCheckpointId").asText()).isEqualTo(chain.get(i - 1).path("checkpointId").asText());
        }
    }
    private List<String> replayed(Stream stream) {
        return stream.events().stream().filter(event -> event.path("type").asText().equals("node_replayed"))
                .map(event -> event.path("nodeId").asText()).toList();
    }
    private JsonNode record(Stream stream, String id) {
        for (JsonNode node : stream.summary().path("timeline")) if (node.path("nodeId").asText().equals(id)) return node;
        throw new AssertionError("Missing node " + id);
    }
    private record Stream(String id, List<JsonNode> events) {
        JsonNode terminal() { return events.getLast(); }
        JsonNode summary() { return terminal().path("payload").path("summary"); }
    }
    private Stream stream(String path, Object body) throws Exception {
        var response = send("POST", path, body);
        assertThat(response.statusCode()).isEqualTo(200);
        List<JsonNode> events = new ArrayList<>();
        for (String line : response.body().split("\\R")) if (line.startsWith("data:")) events.add(mapper.readTree(line.substring(5)));
        return new Stream(response.headers().firstValue("X-Run-Id").orElseThrow(), events);
    }
    private JsonNode json(String method, String path, Object body) throws Exception {
        var response = send(method, path, body);
        assertThat(response.statusCode()).isBetween(200, 299);
        return mapper.readTree(response.body());
    }
    private HttpResponse<String> send(String method, String path, Object body) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).timeout(Duration.ofSeconds(30))
                .header("Content-Type", "application/json").method(method, body == null ? HttpRequest.BodyPublishers.noBody()
                        : HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(body))).build();
        return client.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }
}
