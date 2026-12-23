package com.qyflow.engine.ledger;

import com.qyflow.engine.runtime.TokenUsage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;

import static com.qyflow.engine.ledger.UsageLedgerRepository.Status.*;
import static org.assertj.core.api.Assertions.assertThat;

class UsageLedgerServiceTest {
    private static final String ID = "run:node:1";
    private JdbcTemplate jdbc;
    private UsageLedgerRepository repository;
    private UsageLedgerService ledger;

    @BeforeEach
    void initialize() {
        var dataSource = new DriverManagerDataSource("jdbc:h2:mem:" + UUID.randomUUID()
                + ";MODE=MySQL;DB_CLOSE_DELAY=-1;DATABASE_TO_LOWER=TRUE", "sa", "");
        new ResourceDatabasePopulator(new ClassPathResource("schema-h2.sql")).execute(dataSource);
        jdbc = new JdbcTemplate(dataSource);
        repository = new UsageLedgerRepository(jdbc);
        ledger = at("2026-12-23T23:59:59.900Z");
    }

    @AfterEach
    void close() { jdbc.execute("SHUTDOWN"); }

    @Test
    void reservationAndSettlementAreIdempotentAndPreserveBillingPeriodAcrossMidnight() {
        assertThat(reserve(ledger)).isTrue();
        assertThat(row().status()).isEqualTo(IN_FLIGHT);
        var nextDay = at("2026-12-24T00:00:00.100Z");
        assertThat(reserve(nextDay)).isFalse();
        nextDay.settle(ID, new TokenUsage(7, 11), 200, true);
        nextDay.settle(ID, new TokenUsage(100, 100), 300, true);
        nextDay.release(ID, "CANCELLED", 400);

        var settled = row();
        assertThat(settled.status()).isEqualTo(SETTLED);
        assertThat(settled.billingPeriod()).isEqualTo("2026-12-23");
        assertThat(settled.updatedAt()).isEqualTo(Instant.parse("2026-12-24T00:00:00.100Z"));
        assertThat(settled.promptTokens()).isEqualTo(7);
        assertThat(settled.completionTokens()).isEqualTo(11);
        assertThat(settled.totalTokens()).isEqualTo(18);
        assertThat(settled.latencyMs()).isEqualTo(200);
        assertThat(repository.overview().totalTokensSettled()).isEqualTo(18);
        assertThat(repository.overview().counts()).containsEntry(SETTLED, 1L).containsEntry(IN_FLIGHT, 0L);
    }

    @Test
    void missingUsageAfterContentRemainsPendingInOriginalBillingPeriod() {
        assertThat(reserve(ledger)).isTrue();
        var nextDay = at("2026-12-24T00:00:00.100Z");
        nextDay.settle(ID, null, 13, true);
        nextDay.release(ID, "MODEL_ERROR", 100);
        var pending = row();
        assertThat(pending.status()).isEqualTo(PENDING_RECONCILE);
        assertThat(pending.billingPeriod()).isEqualTo("2026-12-23");
        assertThat(pending.totalTokens()).isZero();
        assertThat(pending.latencyMs()).isEqualTo(13);
    }

    @Test
    void releasesFailureBeforeContentAndIgnoresLaterSettlement() {
        assertThat(reserve(ledger)).isTrue();
        ledger.release(ID, "MODEL_ERROR", 12);
        ledger.settle(ID, new TokenUsage(1, 2), 20, true);
        assertThat(row().status()).isEqualTo(RELEASED);
        assertThat(row().errorCode()).isEqualTo("MODEL_ERROR");
        assertThat(row().latencyMs()).isEqualTo(12);
        assertThat(row().totalTokens()).isZero();
    }

    @Test
    void successfulResponseWithoutUsageOrContentReleasesReservation() {
        assertThat(reserve(ledger)).isTrue();
        ledger.settle(ID, TokenUsage.ZERO, 10, false);
        assertThat(row().status()).isEqualTo(RELEASED);
    }

    private boolean reserve(UsageLedgerService service) {
        return service.reserveInFlight("run", "workflow", "node", 1, "tenant", "pool", "model");
    }

    private UsageLedgerRepository.Row row() {
        var rows = repository.recent(10, null, null, null);
        assertThat(rows).hasSize(1);
        return rows.getFirst();
    }

    private UsageLedgerService at(String instant) {
        return new UsageLedgerService(repository, Clock.fixed(Instant.parse(instant), ZoneOffset.UTC));
    }
}
