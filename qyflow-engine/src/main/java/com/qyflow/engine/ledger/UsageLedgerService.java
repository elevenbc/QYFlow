package com.qyflow.engine.ledger;

import com.qyflow.engine.runtime.TokenUsage;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;

import static com.qyflow.engine.ledger.UsageLedgerRepository.Status;

@Service
public class UsageLedgerService {
    private final UsageLedgerRepository repository;
    private final Clock clock;

    @Autowired
    public UsageLedgerService(UsageLedgerRepository repository) {
        this(repository, Clock.systemUTC());
    }

    UsageLedgerService(UsageLedgerRepository repository, Clock clock) {
        this.repository = repository;
        this.clock = clock;
    }

    public static String callId(String runId, String nodeId, int attempt) {
        return runId + ":" + nodeId + ":" + attempt;
    }

    public boolean reserveInFlight(String runId, String workflowId, String nodeId, int attempt, String tenantId,
                                   String modelPool, String modelName) {
        Instant now = clock.instant();
        return repository.reserve(callId(runId, nodeId, attempt), runId, workflowId, nodeId, tenantId,
                modelPool, modelName, now.atOffset(ZoneOffset.UTC).toLocalDate().toString(), now);
    }

    public void settle(String callId, TokenUsage usage, long latencyMs, boolean contentEmitted) {
        if (usage != null && usage.totalTokens() > 0) {
            repository.finish(callId, Status.SETTLED, usage, latencyMs, null, clock.instant());
        } else if (contentEmitted) {
            repository.finish(callId, Status.PENDING_RECONCILE, TokenUsage.ZERO, latencyMs, null, clock.instant());
        } else {
            release(callId, null, latencyMs);
        }
    }

    public void release(String callId, String errorCode, long latencyMs) {
        repository.finish(callId, Status.RELEASED, TokenUsage.ZERO, latencyMs, errorCode, clock.instant());
    }
}
