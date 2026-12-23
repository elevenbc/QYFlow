package com.qyflow.engine.api;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.ActiveProfiles;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.*;

@ActiveProfiles("h2")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties =
        "spring.datasource.url=jdbc:h2:mem:governance;MODE=MySQL;DB_CLOSE_DELAY=-1;DATABASE_TO_LOWER=TRUE")
class GovernanceAndLabIntegrationTest {
    @LocalServerPort int port;
    @Autowired ObjectMapper mapper;
    private final HttpClient http = HttpClient.newHttpClient();

    @Test
    void overviewAndLimitsExposeLiveConfiguration() throws Exception {
        JsonNode overview = json("GET", "/api/v1/governance/overview", null);
        assertThat(overview.path("admission").path("mode").asText()).isEqualTo("local");
        assertThat(overview.path("cache").path("l1MaxBytes").asLong()).isEqualTo(67_108_864);
        assertThat(overview.path("cluster").path("redisEnabled").asBoolean()).isFalse();
        assertThat(overview.path("cluster").path("instanceId").asText()).isNotBlank();
        assertThat(overview.path("ledger").path("counts").properties().stream().map(Map.Entry::getKey))
                .containsExactlyInAnyOrder("IN_FLIGHT", "SETTLED", "RELEASED", "PENDING_RECONCILE");

        try {
            JsonNode changed = json("PUT", "/api/v1/governance/limits", Map.of(
                    "defaultPoolLimit", 9, "defaultTenantLimit", 5, "waitTimeoutMs", 100, "poolLimits", Map.of("demo", 3)));
            assertThat(changed.path("defaultPoolLimit").asInt()).isEqualTo(9);
            assertThat(changed.path("defaultTenantLimit").asInt()).isEqualTo(5);
            assertThat(changed.path("waitTimeoutMs").asInt()).isEqualTo(100);
            assertThat(changed.path("poolLimits").path("demo").asInt()).isEqualTo(3);
            assertThat(json("GET", "/api/v1/governance/overview", null).path("admission")).isEqualTo(changed);
        } finally {
            resetLimits();
        }
    }

    @Test
    void cacheCompareReportsPerModeOriginReadsAndLatency() throws Exception {
        var result = json("POST", "/api/v1/lab/cache-compare",
                Map.of("workflowId", "demo-react-agent", "iterations", 5));
        assertThat(result.path("revision").asInt()).isEqualTo(1);
        assertThat(result.path("iterations").asInt()).isEqualTo(5);
        JsonNode direct = result.path("results").path("DIRECT_DB");
        JsonNode cached = result.path("results").path("L1_ONLY");
        assertThat(direct.path("originReads").asInt()).isEqualTo(5);
        assertThat(direct.path("l1HitRate").asDouble()).isZero();
        assertThat(cached.path("originReads").asInt()).isEqualTo(1);
        assertThat(cached.path("l1HitRate").asDouble()).isEqualTo(0.8);
        assertThat(cached.path("p50Ms").asDouble()).isPositive();
        assertThat(cached.path("p95Ms").asDouble()).isGreaterThanOrEqualTo(cached.path("p50Ms").asDouble());
        assertThat(result.path("results").has("L1_L2")).isFalse();
    }

    @Test
    void burstMeasuresUpstreamConcurrencyAndMatchesLedgerForFastFailAndWait() throws Exception {
        for (int wait : new int[]{0, 600}) {
            var burst = json("POST", "/api/v1/lab/admission-burst",
                    Map.of("totalRequests", 16, "poolLimit", 4, "modelDelayMs", 250, "waitTimeoutMs", wait));
            int admitted = burst.path("admittedCount").asInt();
            int rejected = burst.path("rejectedCount").asInt();
            assertThat(burst.path("peakConcurrency").asInt()).isBetween(1, 4);
            assertThat(admitted + rejected).isEqualTo(16);
            if (wait == 0) assertThat(rejected).isPositive();
            assertThat(burst.path("activeLeasesAfter").asInt()).isZero();
            assertThat(burst.path("settledRows").asInt()).isEqualTo(admitted);
            String pool = burst.path("modelPool").asText();
            JsonNode rows = json("GET", "/api/v1/governance/ledger?limit=16&status=SETTLED&tenantId=lab&modelPool=" + pool, null);
            assertThat(rows.size()).isEqualTo(admitted);
            assertThat(rows.findValuesAsText("status")).containsOnly("SETTLED");
            assertThat(rows.findValuesAsText("modelPool")).containsOnly(pool);
            assertThat(rows.findValues("totalTokens")).allMatch(value -> value.asLong() > 0);
        }
        var overview = json("GET", "/api/v1/governance/overview", null);
        assertThat(overview.path("admission").path("activeLeases").asInt()).isZero();
        assertThat(overview.path("ledger").path("totalTokensSettled").asLong()).isPositive();
    }

    @Test
    void admissionRejectionIsVisibleInSseAndHistoryWithoutLedgerReservation() throws Exception {
        String tenant = "rejection-test";
        json("PUT", "/api/v1/governance/limits", Map.of("poolLimits", Map.of("default-pool", 0)));
        try {
            var response = send("POST", "/api/v1/runs/stream", Map.of("workflowId", "demo-multi-agent-research",
                    "tenantId", tenant, "cacheMode", "DIRECT_DB"));
            String id = response.headers().firstValue("X-Run-Id").orElseThrow();
            assertThat(response.body()).contains("node_end", "run_error", "\"errorCode\":\"ADMISSION_REJECTED\"")
                    .doesNotContain("node_token");
            for (String line : response.body().split("\\R")) {
                if (!line.startsWith("data:")) continue;
                var event = mapper.readTree(line.substring(5));
                if (event.path("type").asText().equals("run_error")) {
                    assertThat(event.path("payload").path("errorCode").asText()).isEqualTo("ADMISSION_REJECTED");
                }
                if (event.path("type").asText().equals("node_end") && !event.path("nodeId").asText().equals("start")
                        && event.path("payload").path("record").path("errorMessage").asText().contains("admission rejected")) {
                    assertThat(event.path("payload").path("errorCode").asText()).isEqualTo("ADMISSION_REJECTED");
                }
            }
            assertThat(json("GET", "/api/v1/runs/" + id, null).path("status").asText()).isEqualTo("REJECTED");
            assertThat(json("GET", "/api/v1/governance/ledger?tenantId=" + tenant, null).size()).isZero();
        } finally {
            resetLimits();
        }
    }

    @Test
    void agentGraphModelCallsUseAdmissionAndLedger() throws Exception {
        String pool = "agent-test-pool";
        String tenant = "agent-test-tenant";
        var spec = Map.of("id", "guarded-agent", "name", "Guarded Agent", "schemaVersion", 1, "nodes", List.of(
                        Map.of("id", "start", "type", "START"),
                        Map.of("id", "agent", "type", "AGENT_GRAPH", "config", Map.of("tools", List.of(),
                                "modelPool", pool, "model", Map.of("provider", "mock", "name", "test-model", "ttftMs", 0, "streamMs", 0))),
                        Map.of("id", "end", "type", "END", "config", Map.of("template", "{{nodes.agent.output}}"))),
                "edges", List.of(Map.of("id", "s-a", "source", "start", "target", "agent", "kind", "NORMAL"),
                        Map.of("id", "a-e", "source", "agent", "target", "end", "kind", "NORMAL")));
        var response = send("POST", "/api/v1/runs/stream", Map.of("inlineSpec", spec, "tenantId", tenant));
        assertThat(response.body()).contains("run_end", "node_token");
        var rows = json("GET", "/api/v1/governance/ledger?tenantId=" + tenant + "&modelPool=" + pool, null);
        assertThat(rows.size()).isEqualTo(1);
        assertThat(rows.get(0).path("status").asText()).isEqualTo("SETTLED");
        assertThat(rows.get(0).path("modelName").asText()).isEqualTo("test-model");
    }

    private void resetLimits() throws Exception {
        json("PUT", "/api/v1/governance/limits", Map.of("defaultPoolLimit", 8, "defaultTenantLimit", 4,
                "waitTimeoutMs", 0, "poolLimits", Map.of()));
    }

    private JsonNode json(String method, String path, Object body) throws Exception {
        return mapper.readTree(send(method, path, body).body());
    }

    private HttpResponse<String> send(String method, String path, Object body) throws Exception {
        var payload = body == null ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(body));
        var request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .timeout(Duration.ofSeconds(20)).header("Content-Type", "application/json").method(method, payload).build();
        var response = http.send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
        return response;
    }
}
