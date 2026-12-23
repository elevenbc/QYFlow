package com.qyflow.engine.api;

import com.fasterxml.jackson.databind.*;
import com.qyflow.engine.graph.*;
import com.qyflow.engine.runtime.EngineExecutors;
import com.qyflow.engine.storage.DemoWorkflows;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.ActiveProfiles;
import java.io.*;
import java.net.URI;
import java.net.InetSocketAddress;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import static org.assertj.core.api.Assertions.*;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"qyflow.engine.run-threads=2", "qyflow.engine.run-queue=1",
                "qyflow.engine.allow-loopback-tools=true", "qyflow.engine.model-endpoint=mock://local"})
@ActiveProfiles("h2")
class OrchestratorAndApiIntegrationTest {
    @LocalServerPort int port;
    @Autowired ObjectMapper mapper;
    @Autowired EngineExecutors pools;
    private final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5))
            .version(HttpClient.Version.HTTP_1_1).build();

    private HttpRequest request(String method, String path, Object body) throws Exception {
        HttpRequest.BodyPublisher publisher = body == null ? HttpRequest.BodyPublishers.noBody() :
                HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(body), StandardCharsets.UTF_8);
        return HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).timeout(Duration.ofSeconds(30))
                .header("Content-Type", "application/json").method(method, publisher).build();
    }

    private JsonNode json(String method, String path, Object body) throws Exception {
        HttpResponse<String> response = client.send(request(method, path, body), HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
        return mapper.readTree(response.body());
    }

    @Test void seededDemosPublishImmutableRevisionsAndDeleteDraft() throws Exception {
        JsonNode workflows = json("GET", "/api/v1/workflows", null);
        assertThat(workflows.findValuesAsText("id")).contains("demo-multi-agent-research", "demo-diamond-fallback", "demo-react-agent");
        JsonNode demo = json("GET", "/api/v1/workflows/demo-multi-agent-research", null);
        assertThat(demo.path("publishedRevision").asInt()).isEqualTo(1);
        WorkflowSpec spec = new WorkflowSpec("integration-publish", "Original", "", 1, DemoWorkflows.react().nodes(),
                DemoWorkflows.react().edges(), Map.of());
        JsonNode saved = json("POST", "/api/v1/workflows", spec);
        assertThat(saved.path("publishedRevision").asInt()).isZero();
        JsonNode first = json("POST", "/api/v1/workflows/integration-publish/publish", null);
        assertThat(first.path("revision").asInt()).isEqualTo(1);
        WorkflowSpec updated = new WorkflowSpec(spec.id(), "Updated", spec.description(), 1, spec.nodes(), spec.edges(), Map.of());
        json("POST", "/api/v1/workflows", updated);
        JsonNode second = json("POST", "/api/v1/workflows/integration-publish/publish", null);
        assertThat(second.path("revision").asInt()).isEqualTo(2);
        assertThat(second.path("sha256").asText()).isNotEqualTo(first.path("sha256").asText());
        JsonNode detail = json("GET", "/api/v1/workflows/integration-publish", null);
        assertThat(detail.path("revisions").size()).isEqualTo(2);
        assertThat(client.send(request("DELETE", "/api/v1/workflows/integration-publish", null), HttpResponse.BodyHandlers.ofString())
                .statusCode()).isEqualTo(204);
    }

    @Test void sseStreamPersistsTimelineAndTokensAndHasMonotonicSequence() throws Exception {
        HttpResponse<String> stream = client.send(request("POST", "/api/v1/runs/stream", Map.of("workflowId",
                "demo-multi-agent-research", "inputs", Map.of("topic", "人工智能"), "tenantId", "integration",
                "maxConcurrency", 4)), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        assertThat(stream.statusCode()).isEqualTo(200);
        assertThat(stream.headers().firstValue("Content-Type").orElseThrow()).startsWith("text/event-stream");
        String runId = stream.headers().firstValue("X-Run-Id").orElseThrow();
        List<JsonNode> events = events(stream.body());
        assertThat(events.getFirst().path("type").asText()).isEqualTo("run_start");
        assertThat(events.getLast().path("type").asText()).isEqualTo("run_end");
        assertThat(events).anyMatch(event -> event.path("type").asText().equals("node_token"));
        for (int i = 0; i < events.size(); i++) assertThat(events.get(i).path("seq").asLong()).isEqualTo(i + 1);
        JsonNode run = json("GET", "/api/v1/runs/" + runId, null);
        assertThat(run.path("status").asText()).isEqualTo("SUCCEEDED");
        assertThat(run.path("timeline").size()).isEqualTo(6);
        assertThat(run.path("totalCompletionTokens").asLong()).isPositive();
        assertThat(run.path("ttftMs").asLong()).isPositive();
        assertThat(json("GET", "/api/v1/runs", null).findValuesAsText("runId")).contains(runId);
    }

    @Test void cancelsActiveRunViaEndpoint() throws Exception {
        HttpResponse<InputStream> stream = client.send(request("POST", "/api/v1/runs/stream",
                Map.of("workflowId", "demo-multi-agent-research", "inputs", Map.of("topic", "cancel"))),
                HttpResponse.BodyHandlers.ofInputStream());
        assertThat(stream.statusCode()).isEqualTo(200);
        String runId = stream.headers().firstValue("X-Run-Id").orElseThrow();
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(stream.body(), StandardCharsets.UTF_8))) {
            assertThat(reader.readLine()).isNotNull();
            assertThat(json("POST", "/api/v1/runs/" + runId + "/cancel", null).path("cancelled").asBoolean()).isTrue();
            String remainder = reader.lines().reduce("", (a, b) -> a + "\n" + b);
            assertThat(remainder).contains("run_cancelled");
        }
        assertThat(json("GET", "/api/v1/runs/" + runId, null).path("status").asText()).isEqualTo("CANCELLED");
    }

    @Test void compareShowsParallelSpeedupAndIdenticalTokens() throws Exception {
        JsonNode result = json("POST", "/api/v1/lab/compare", Map.of("workflowId", "demo-multi-agent-research",
                "inputs", Map.of("topic", "AI"), "maxConcurrency", 4));
        JsonNode serial = result.path("serial"), parallel = result.path("parallel");
        assertThat(serial.path("executionMode").asText()).isEqualTo("SERIAL");
        assertThat(parallel.path("executionMode").asText()).isEqualTo("PARALLEL");
        assertThat(serial.path("timeline").size()).isEqualTo(6);
        assertThat(parallel.path("timeline").size()).isEqualTo(6);
        assertThat(serial.path("totalPromptTokens").asLong()).isEqualTo(parallel.path("totalPromptTokens").asLong());
        assertThat(serial.path("totalCompletionTokens").asLong()).isEqualTo(parallel.path("totalCompletionTokens").asLong());
        assertThat(serial.path("outputText").asText()).isEqualTo(parallel.path("outputText").asText());
        assertThat(result.path("speedup").asDouble()).isGreaterThan(1.8);
    }

    @Test void orchestratorGeneratesAndValidatesComplexChineseAndEnglishIntent() throws Exception {
        JsonNode draft = json("POST", "/api/v1/orchestrator/draft",
                Map.of("requirement", "HTTP 接口获取数据，多 Agent 并行投研分析，风险审批和 ReAct 工具调用"));
        JsonNode spec = draft.path("spec");
        assertThat(draft.path("validationStatus").path("valid").asBoolean()).isTrue();
        assertThat(spec.findValuesAsText("type")).contains("START", "END", "LLM", "HTTP_TOOL", "CONDITION", "AGENT_GRAPH");
        assertThat(json("POST", "/api/v1/orchestrator/validate", spec).path("valid").asBoolean()).isTrue();
        JsonNode english = json("POST", "/api/v1/orchestrator/draft", Map.of("requirement", "Parallel multi-agent analysis with conditional routing"));
        assertThat(english.path("validationStatus").path("topologyOrder").size()).isGreaterThan(5);
        JsonNode invalid = json("POST", "/api/v1/orchestrator/validate", Map.of("id", "bad", "name", "Invalid", "schemaVersion", 1,
                "nodes", List.of(), "edges", List.of(), "metadata", Map.of()));
        assertThat(invalid.path("valid").asBoolean()).isFalse();
        assertThat(invalid.path("errors").size()).isGreaterThanOrEqualTo(2);
    }

    @Test void realOrchestratorUsesJsonPromptAndCompilerValidation() throws Exception {
        HttpServer model = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        model.createContext("/v1/chat/completions", exchange -> {
            try (exchange) {
                JsonNode request = mapper.readTree(exchange.getRequestBody());
                String prompt = request.path("messages").path(0).path("content").asText();
                if (!prompt.contains("schemaVersion") || !request.path("stream").asBoolean()) {
                    exchange.sendResponseHeaders(400, -1);
                    return;
                }
                String generated = mapper.writeValueAsString(DemoWorkflows.react());
                String event = mapper.writeValueAsString(Map.of("choices", List.of(Map.of("delta", Map.of("content", generated)))));
                exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
                exchange.sendResponseHeaders(200, 0);
                exchange.getResponseBody().write(("data: " + event + "\n\ndata: [DONE]\n\n").getBytes(StandardCharsets.UTF_8));
            }
        });
        model.start();
        try {
            JsonNode draft = json("POST", "/api/v1/orchestrator/draft", Map.of("requirement", "Build a controlled agent",
                    "model", Map.of("endpoint", "http://127.0.0.1:" + model.getAddress().getPort(), "apiKey", "local-test-key")));
            assertThat(draft.path("spec").path("id").asText()).isEqualTo("demo-react-agent");
            assertThat(draft.path("validationStatus").path("valid").asBoolean()).isTrue();
        } finally { model.stop(0); }
    }

    @Test void runUsesSelectedImmutableRevisionDraftOrInlineSpec() throws Exception {
        String id = "revision-selection";
        WorkflowSpec first = textWorkflow(id, "published answer");
        WorkflowSpec second = textWorkflow(id, "draft answer");
        json("POST", "/api/v1/workflows", first);
        json("POST", "/api/v1/workflows/" + id + "/publish", null);
        json("POST", "/api/v1/workflows", second);
        try {
            assertThat(streamSummary(Map.of("workflowId", id)).path("outputText").asText()).isEqualTo("published answer");
            assertThat(streamSummary(Map.of("workflowId", id, "usePublished", false)).path("outputText").asText()).isEqualTo("draft answer");
            json("POST", "/api/v1/workflows/" + id + "/publish", null);
            assertThat(streamSummary(Map.of("workflowId", id, "revision", 1)).path("outputText").asText()).isEqualTo("published answer");
            assertThat(streamSummary(Map.of("inlineSpec", textWorkflow("inline-test", "inline answer"))).path("outputText").asText()).isEqualTo("inline answer");
        } finally {
            client.send(request("DELETE", "/api/v1/workflows/" + id, null), HttpResponse.BodyHandlers.discarding());
        }
    }

    private WorkflowSpec textWorkflow(String id, String text) {
        return new WorkflowSpec(id, id, "", 1, List.of(
                DemoWorkflows.node("start", NodeType.START, "Start", 0, 0, Map.of()),
                DemoWorkflows.node("end", NodeType.END, "End", 200, 0, Map.of("template", text))),
                List.of(DemoWorkflows.edge("start", "end")), Map.of());
    }

    private JsonNode streamSummary(Map<String, Object> request) throws Exception {
        HttpResponse<String> response = client.send(request("POST", "/api/v1/runs/stream", request), HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(200);
        JsonNode terminal = events(response.body()).getLast();
        assertThat(terminal.path("type").asText()).isEqualTo("run_end");
        return terminal.path("payload").path("summary");
    }

    @Test void saturatingRunPoolReturnsJson503BeforeStreamOpens() throws Exception {
        Semaphore entered = new Semaphore(0);
        CountDownLatch release = new CountDownLatch(1), finished = new CountDownLatch(3);
        Runnable blocker = () -> {
            entered.release();
            try { release.await(); } catch (InterruptedException ex) { Thread.currentThread().interrupt(); }
            finally { finished.countDown(); }
        };
        try {
            pools.runExecutor.execute(blocker);
            assertThat(entered.tryAcquire(2, TimeUnit.SECONDS)).isTrue();
            pools.runExecutor.execute(blocker);
            assertThat(entered.tryAcquire(2, TimeUnit.SECONDS)).isTrue();
            pools.runExecutor.execute(blocker);
            HttpResponse<String> response = client.send(request("POST", "/api/v1/runs/stream", Map.of("workflowId",
                    "demo-multi-agent-research")), HttpResponse.BodyHandlers.ofString());
            assertThat(response.statusCode()).isEqualTo(503);
            assertThat(response.headers().firstValue("Content-Type").orElseThrow()).startsWith("application/json");
            assertThat(response.headers().firstValue("X-Run-Id")).isEmpty();
            assertThat(mapper.readTree(response.body()).path("code").asText()).isEqualTo("ENGINE_BUSY");
        } finally {
            release.countDown();
            assertThat(finished.await(2, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test void complexEnterpriseDemoWorkflowsExecuteAndBranchCleanly() throws Exception {
        JsonNode workflows = json("GET", "/api/v1/workflows", null);
        assertThat(workflows.findValuesAsText("id")).contains(
                "demo-multi-agent-research",
                "demo-ecommerce-aftersale",
                "demo-sre-incident-triage",
                "demo-code-pr-review",
                "demo-diamond-fallback",
                "demo-react-agent");

        // 1. E-commerce aftersale: high amount (>500) takes ReAct fraud review + senior decision; skips fast refund
        JsonNode highAmount = streamSummary(Map.of("workflowId", "demo-ecommerce-aftersale",
                "inputs", Map.of("orderId", "ORD-1001", "amount", 1299, "issue", "外包装破损", "failDecision", false),
                "maxConcurrency", 4));
        assertThat(highAmount.path("status").asText()).isEqualTo("SUCCEEDED");
        Map<String, String> highStatuses = nodeStatuses(highAmount);
        assertThat(highStatuses.get("fraud_agent")).isEqualTo("SUCCEEDED");
        assertThat(highStatuses.get("senior_decision")).isEqualTo("SUCCEEDED");
        assertThat(highStatuses.get("manual_fallback")).isEqualTo("SKIPPED");
        assertThat(highStatuses.get("fast_refund_api")).isEqualTo("SKIPPED");
        assertThat(highStatuses.get("reply_writer")).isEqualTo("SUCCEEDED");

        // 2. E-commerce aftersale: small amount (<=500) takes fast refund; skips ReAct & expert path
        JsonNode lowAmount = streamSummary(Map.of("workflowId", "demo-ecommerce-aftersale",
                "inputs", Map.of("orderId", "ORD-1002", "amount", 199, "issue", "拍错了申请退款"),
                "maxConcurrency", 4));
        assertThat(lowAmount.path("status").asText()).isEqualTo("SUCCEEDED");
        Map<String, String> lowStatuses = nodeStatuses(lowAmount);
        assertThat(lowStatuses.get("fast_refund_api")).isEqualTo("SUCCEEDED");
        assertThat(lowStatuses.get("fraud_agent")).isEqualTo("SKIPPED");
        assertThat(lowStatuses.get("senior_decision")).isEqualTo("SKIPPED");
        assertThat(lowStatuses.get("reply_writer")).isEqualTo("SUCCEEDED");

        // 3. SRE incident triage (P0): 3-way parallel diagnosis + P0 escalation
        JsonNode sreP0 = streamSummary(Map.of("workflowId", "demo-sre-incident-triage",
                "inputs", Map.of("service", "payment-gateway", "severity", "P0", "symptom", "P99 飙升", "failLogAgent", false),
                "maxConcurrency", 4));
        assertThat(sreP0.path("status").asText()).isEqualTo("SUCCEEDED");
        Map<String, String> sreStatuses = nodeStatuses(sreP0);
        assertThat(sreStatuses.get("perf_agent")).isEqualTo("SUCCEEDED");
        assertThat(sreStatuses.get("logs_agent")).isEqualTo("SUCCEEDED");
        assertThat(sreStatuses.get("log_fallback")).isEqualTo("SKIPPED");
        assertThat(sreStatuses.get("change_audit")).isEqualTo("SUCCEEDED");
        assertThat(sreStatuses.get("oncall_dispatch")).isEqualTo("SUCCEEDED");
        assertThat(sreStatuses.get("end_p0")).isEqualTo("SUCCEEDED");
        assertThat(sreStatuses.get("end_normal")).isEqualTo("SKIPPED");

        // 4. Enterprise PR 4-way parallel code review
        JsonNode prReview = streamSummary(Map.of("workflowId", "demo-code-pr-review",
                "inputs", Map.of("repo", "qyflow/core-engine", "prId", "PR-418", "summary", "Redis Lua 优化", "blockOnHighRisk", false),
                "maxConcurrency", 4));
        assertThat(prReview.path("status").asText()).isEqualTo("SUCCEEDED");
        Map<String, String> prStatuses = nodeStatuses(prReview);
        assertThat(prStatuses.get("security_reviewer")).isEqualTo("SUCCEEDED");
        assertThat(prStatuses.get("perf_reviewer")).isEqualTo("SUCCEEDED");
        assertThat(prStatuses.get("style_reviewer")).isEqualTo("SUCCEEDED");
        assertThat(prStatuses.get("end_approve")).isEqualTo("SUCCEEDED");
        assertThat(prStatuses.get("end_block")).isEqualTo("SKIPPED");
    }

    private Map<String, String> nodeStatuses(JsonNode summary) {
        Map<String, String> map = new HashMap<>();
        for (JsonNode item : summary.path("timeline")) {
            map.put(item.path("nodeId").asText(), item.path("status").asText());
        }
        return map;
    }

    @Test void actuatorMetricsAndCorsAreAvailable() throws Exception {
        assertThat(json("GET", "/actuator/health", null).path("status").asText()).isEqualTo("UP");
        assertThat(json("GET", "/actuator/metrics", null).path("names").size()).isPositive();
        assertThat(json("GET", "/api/v1/metrics/overview", null).has("pools")).isTrue();
        HttpResponse<String> cors = client.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/v1/workflows"))
                .header("Origin", "http://localhost:5173").GET().build(), HttpResponse.BodyHandlers.ofString());
        assertThat(cors.headers().firstValue("Access-Control-Allow-Origin")).contains("http://localhost:5173");
    }

    private List<JsonNode> events(String body) throws Exception {
        List<JsonNode> events = new ArrayList<>();
        for (String line : body.split("\\R")) if (line.startsWith("data:")) events.add(mapper.readTree(line.substring(5)));
        return events;
    }
}

