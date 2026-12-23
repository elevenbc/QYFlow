package com.qyflow.engine.nodes;

import com.qyflow.engine.admission.ModelAdmissionService;
import com.qyflow.engine.ledger.UsageLedgerService;
import com.qyflow.engine.runtime.Cancellation;
import com.qyflow.engine.runtime.NodeContext;
import org.springframework.stereotype.Component;

import java.util.concurrent.CancellationException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

@Component
public class GuardedModelExecutor {
    public static final class UpstreamProbe {
        private final AtomicInteger active = new AtomicInteger();
        private final AtomicInteger peak = new AtomicInteger();

        private void started() { peak.accumulateAndGet(active.incrementAndGet(), Math::max); }
        private void finished() { active.decrementAndGet(); }
        public int peak() { return peak.get(); }
    }

    public record Scope(ModelAdmissionService.Limits limits, UpstreamProbe probe) {}

    private final ModelAdmissionService admission;
    private final UsageLedgerService ledger;
    private final ModelClient client;

    public GuardedModelExecutor(ModelAdmissionService admission, UsageLedgerService ledger, ModelClient client) {
        this.admission = admission;
        this.ledger = ledger;
        this.client = client;
    }

    public ModelClient.Completion complete(String pool, String nodeId, NodeContext context, ModelClient.Request request,
                                           Consumer<String> token) throws Exception {
        Cancellation cancellation = context.cancellation();
        Scope scope = context.modelScope();
        var limits = scope == null ? admission.limitsFor(pool) : scope.limits();
        try (var lease = admission.acquire(pool, context.tenantId(), cancellation, limits)) {
            cancellation.check();
            String callId = UsageLedgerService.callId(context.runId(), nodeId, context.attemptId());
            if (!ledger.reserveInFlight(context.runId(), context.workflowId(), nodeId, context.attemptId(),
                    context.tenantId(), pool, request.model())) {
                throw new IllegalStateException("Model call is already recorded: " + callId);
            }

            long started = System.nanoTime();
            AtomicBoolean emitted = new AtomicBoolean();
            ModelClient.Completion completion;
            try {
                cancellation.check();
                UpstreamProbe probe = scope == null ? null : scope.probe();
                if (probe != null) probe.started();
                try {
                    completion = client.complete(request, cancellation, delta -> {
                        if (delta != null && !delta.isEmpty()) emitted.set(true);
                        token.accept(delta);
                    });
                } finally {
                    if (probe != null) probe.finished();
                }
            } catch (Exception ex) {
                try {
                    finish(callId, started, emitted.get(), null, cancellation.isCancelled()
                            || ex instanceof CancellationException || ex instanceof InterruptedException ? "CANCELLED" : "MODEL_ERROR");
                } catch (RuntimeException ledgerError) {
                    ex.addSuppressed(ledgerError);
                }
                throw ex;
            }
            finish(callId, started, emitted.get(), completion, null);
            return completion;
        }
    }

    private void finish(String callId, long started, boolean emitted, ModelClient.Completion completion, String errorCode) {
        long latency = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
        boolean interrupted = Thread.interrupted();
        try {
            if (completion != null) {
                ledger.settle(callId, completion.usage(), latency, emitted || !completion.content().isEmpty());
            } else if (emitted) {
                ledger.settle(callId, null, latency, true);
            } else {
                ledger.release(callId, errorCode, latency);
            }
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }
}
