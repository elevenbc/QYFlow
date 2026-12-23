package com.qyflow.engine.api;

import com.qyflow.engine.admission.ModelAdmissionService;
import com.qyflow.engine.ledger.UsageLedgerRepository;
import com.qyflow.engine.revision.RevisionCacheService;
import com.qyflow.engine.runtime.ClusterCancellationBus;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Locale;
import java.util.Map;

@RestController
@RequestMapping("/api/v1/governance")
public class GovernanceController {
    public record LimitsUpdate(Integer defaultPoolLimit, Integer defaultTenantLimit, Long waitTimeoutMs,
                               Map<String, Integer> poolLimits) {}
    public record Cluster(boolean redisEnabled, String instanceId) {}
    public record Overview(ModelAdmissionService.Overview admission, RevisionCacheService.Overview cache,
                           UsageLedgerRepository.Overview ledger, Cluster cluster) {}

    private final ModelAdmissionService admission;
    private final RevisionCacheService cache;
    private final UsageLedgerRepository ledger;
    private final ClusterCancellationBus cluster;

    public GovernanceController(ModelAdmissionService admission, RevisionCacheService cache,
                                UsageLedgerRepository ledger, ClusterCancellationBus cluster) {
        this.admission = admission;
        this.cache = cache;
        this.ledger = ledger;
        this.cluster = cluster;
    }

    @GetMapping("/overview")
    public Overview overview() {
        return new Overview(admission.overview(), cache.overview(), ledger.overview(),
                new Cluster(cluster.redisEnabled(), cluster.instanceId()));
    }

    @GetMapping("/ledger")
    public List<UsageLedgerRepository.Row> ledger(@RequestParam(defaultValue = "50") int limit,
                                                 @RequestParam(required = false) String status,
                                                 @RequestParam(required = false) String tenantId,
                                                 @RequestParam(required = false) String modelPool) {
        var selected = status == null || status.isBlank() ? null
                : UsageLedgerRepository.Status.valueOf(status.toUpperCase(Locale.ROOT));
        return ledger.recent(Math.max(1, Math.min(200, limit)), selected, tenantId, modelPool);
    }

    @PutMapping("/limits")
    public ModelAdmissionService.Overview limits(@RequestBody LimitsUpdate update) {
        admission.updateLimits(update.defaultPoolLimit(), update.defaultTenantLimit(), update.waitTimeoutMs(), update.poolLimits());
        return admission.overview();
    }
}
