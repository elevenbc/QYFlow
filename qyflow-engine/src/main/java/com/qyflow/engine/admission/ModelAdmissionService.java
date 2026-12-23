package com.qyflow.engine.admission;

import com.qyflow.engine.runtime.Cancellation;
import com.qyflow.engine.runtime.ClusterRedisProperties;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import static com.qyflow.engine.admission.AdmissionRejectedException.Reason;

@Service
public class ModelAdmissionService {
    private static final Logger log = LoggerFactory.getLogger(ModelAdmissionService.class);
    public static final String DEFAULT_POOL = "default-pool";

    public record Limits(int poolLimit, int tenantLimit, long waitTimeoutMs) {
        public Limits {
            if (poolLimit < 0 || tenantLimit < 0 || waitTimeoutMs < 0) {
                throw new IllegalArgumentException("Pool limit, tenant limit and wait timeout must be nonnegative");
            }
        }
    }

    private record Configuration(Limits defaults, Map<String, Integer> pools, Map<String, Limits> overrides) {
        Limits forPool(String pool) {
            Limits override = overrides.get(pool);
            if (override != null) return override;
            return new Limits(pools.getOrDefault(pool, defaults.poolLimit()), defaults.tenantLimit(), defaults.waitTimeoutMs());
        }
    }

    public record Overview(String mode, int defaultPoolLimit, int defaultTenantLimit, long waitTimeoutMs,
                           Map<String, Integer> poolLimits, int activeLeases, long admittedCount,
                           long rejectedCount, long waitTimeoutCount) {}

    private final AdmissionProperties properties;
    private final AdmissionProperties.Mode mode;
    private final LeaseBackend local = new LocalLeaseBackend();
    private final LeaseBackend backend;
    private final ScheduledThreadPoolExecutor heartbeat = new ScheduledThreadPoolExecutor(2, task -> {
        Thread thread = new Thread(task, "qyflow-admission-heartbeat");
        thread.setDaemon(true);
        return thread;
    });
    private final Set<LeaseBackend.Key> active = ConcurrentHashMap.newKeySet();
    private final Counter admitted;
    private final Map<Reason, Counter> rejected = new EnumMap<>(Reason.class);
    private final Counter waitTimeout;
    private volatile Configuration configuration;

    @Autowired
    public ModelAdmissionService(AdmissionProperties properties, ClusterRedisProperties cluster,
                                 ObjectProvider<StringRedisTemplate> redis, MeterRegistry metrics) {
        this(properties, cluster, cluster.enabled() ? redis.getIfAvailable() : null, metrics);
    }

    ModelAdmissionService(AdmissionProperties properties, ClusterRedisProperties cluster,
                          StringRedisTemplate redis, MeterRegistry metrics) {
        this.properties = properties;
        mode = properties.mode() != null ? properties.mode()
                : cluster.enabled() ? AdmissionProperties.Mode.REDIS : AdmissionProperties.Mode.LOCAL;
        backend = mode == AdmissionProperties.Mode.LOCAL ? local : new RedisLeaseBackend(cluster.enabled() ? redis : null);
        updateLimits(properties.defaultPoolLimit(), properties.defaultTenantLimit(), properties.waitTimeoutMs(), properties.poolLimits());
        heartbeat.setRemoveOnCancelPolicy(true);
        admitted = metrics.counter("qyflow.admission.admitted");
        for (Reason reason : Reason.values()) {
            rejected.put(reason, metrics.counter("qyflow.admission.rejected", "reason", reason.name().toLowerCase(Locale.ROOT)));
        }
        waitTimeout = metrics.counter("qyflow.admission.wait.timeout");
        Gauge.builder("qyflow.admission.active.leases", active, Set::size).register(metrics);
    }

    public synchronized void updateLimits(String pool, int poolLimit, int tenantLimit, long waitTimeoutMs) {
        validatePool(pool);
        Configuration current = configuration;
        Map<String, Limits> overrides = new LinkedHashMap<>(current.overrides());
        overrides.put(pool, new Limits(poolLimit, tenantLimit, waitTimeoutMs));
        configuration = new Configuration(current.defaults(), current.pools(), Map.copyOf(overrides));
    }

    public synchronized void updateLimits(Integer poolLimit, Integer tenantLimit, Long waitTimeoutMs,
                                              Map<String, Integer> poolLimits) {
        Limits defaults = configuration == null
                ? new Limits(properties.defaultPoolLimit(), properties.defaultTenantLimit(), properties.waitTimeoutMs())
                : configuration.defaults();
        Limits updated = new Limits(poolLimit == null ? defaults.poolLimit() : poolLimit,
                tenantLimit == null ? defaults.tenantLimit() : tenantLimit,
                waitTimeoutMs == null ? defaults.waitTimeoutMs() : waitTimeoutMs);
        Map<String, Integer> pools = poolLimits == null ? configuration.pools() : poolLimits;
        pools.forEach((pool, limit) -> {
            validatePool(pool);
            if (limit == null || limit < 0) throw new IllegalArgumentException("Pool limit must be nonnegative");
        });
        Map<String, Limits> overrides = configuration == null || poolLimits != null ? Map.of() : configuration.overrides();
        configuration = new Configuration(updated, Map.copyOf(pools), overrides);
    }

    public Limits limitsFor(String pool) { return configuration.forPool(pool); }

    public Lease acquire(String pool, String tenant, Cancellation cancellation) throws InterruptedException {
        return acquire(pool, tenant, cancellation, limitsFor(pool));
    }

    public Lease acquire(String pool, String tenant, Cancellation cancellation, Limits limits) throws InterruptedException {
        validatePool(pool);
        var key = new LeaseBackend.Key(pool, tenant, UUID.randomUUID().toString());
        long started = System.nanoTime();
        long waitNanos = TimeUnit.MILLISECONDS.toNanos(limits.waitTimeoutMs());
        long pollNanos = TimeUnit.MILLISECONDS.toNanos(properties.waitPollMs());

        while (true) {
            cancellation.check();
            LeaseBackend selected = backend;
            LeaseBackend.Result result;
            try {
                result = selected.acquire(key, properties.leaseTtlMs(), limits.poolLimit(), limits.tenantLimit());
            } catch (DataAccessException ex) {
                cancellation.check();
                if (properties.failClosed()) throw reject(Reason.REDIS_UNAVAILABLE);
                selected = local;
                result = selected.acquire(key, properties.leaseTtlMs(), limits.poolLimit(), limits.tenantLimit());
            }

            if (result == LeaseBackend.Result.ADMITTED) {
                Lease lease = new Lease(selected, key, cancellation);
                active.add(key);
                try {
                    cancellation.check();
                    if (waitNanos > 0 && System.nanoTime() - started >= waitNanos) throw reject(Reason.WAIT_TIMEOUT);
                    lease.start();
                    admitted.increment();
                    return lease;
                } catch (RuntimeException ex) {
                    lease.close();
                    throw ex;
                }
            }

            cancellation.check();
            if (waitNanos == 0) throw reject(result == LeaseBackend.Result.POOL_EXHAUSTED
                    ? Reason.POOL_EXHAUSTED : Reason.TENANT_EXHAUSTED);
            long remaining = waitNanos - (System.nanoTime() - started);
            if (remaining <= 0) throw reject(Reason.WAIT_TIMEOUT);
            TimeUnit.NANOSECONDS.sleep(Math.min(pollNanos, remaining));
            cancellation.check();
            if (System.nanoTime() - started >= waitNanos) throw reject(Reason.WAIT_TIMEOUT);
        }
    }

    private AdmissionRejectedException reject(Reason reason) {
        rejected.get(reason).increment();
        if (reason == Reason.WAIT_TIMEOUT) waitTimeout.increment();
        return new AdmissionRejectedException(reason);
    }

    public Overview overview() {
        Configuration config = configuration;
        var pools = new LinkedHashMap<>(config.pools());
        config.overrides().forEach((pool, limits) -> pools.put(pool, limits.poolLimit()));
        return new Overview(mode.name().toLowerCase(Locale.ROOT), config.defaults().poolLimit(),
                config.defaults().tenantLimit(), config.defaults().waitTimeoutMs(), Map.copyOf(pools), active.size(),
                (long) admitted.count(), (long) rejected.values().stream().mapToDouble(Counter::count).sum(),
                (long) waitTimeout.count());
    }

    public int activeLeases(String pool) {
        return (int) active.stream().filter(key -> key.pool().equals(pool)).count();
    }

    private static void validatePool(String pool) {
        if (pool == null || pool.isBlank() || pool.length() > 128 || pool.indexOf('{') >= 0 || pool.indexOf('}') >= 0) {
            throw new IllegalArgumentException("Invalid modelPool");
        }
    }

    @PreDestroy
    void shutdown() { heartbeat.shutdownNow(); }

    public final class Lease implements AutoCloseable {
        private final LeaseBackend backend;
        private final LeaseBackend.Key key;
        private final Cancellation cancellation;
        private ScheduledFuture<?> renewal;
        private boolean closed;

        private Lease(LeaseBackend backend, LeaseBackend.Key key, Cancellation cancellation) {
            this.backend = backend;
            this.key = key;
            this.cancellation = cancellation;
        }

        private synchronized void start() {
            long interval = Math.max(1000, properties.leaseTtlMs() / 3);
            renewal = heartbeat.scheduleWithFixedDelay(this::renew, interval, interval, TimeUnit.MILLISECONDS);
        }

        private synchronized void renew() {
            if (closed) return;
            try {
                if (backend.renew(key, properties.leaseTtlMs())) return;
            } catch (DataAccessException ex) {
                log.warn("Could not renew lease for pool {}", key.pool(), ex);
            }
            renewal.cancel(false);
            cancellation.cancel();
        }

        @Override
        public synchronized void close() {
            if (closed) return;
            closed = true;
            if (renewal != null) renewal.cancel(false);
            boolean interrupted = Thread.interrupted();
            try {
                backend.release(key);
            } catch (DataAccessException ex) {
                log.warn("Could not release lease for pool {}; Redis TTL will expire it", key.pool(), ex);
            } finally {
                active.remove(key);
                if (interrupted) Thread.currentThread().interrupt();
            }
        }
    }
}
