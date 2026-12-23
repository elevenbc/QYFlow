package com.qyflow.engine.revision;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Expiry;
import com.qyflow.engine.graph.CompiledPlan;
import com.qyflow.engine.graph.GraphCompiler;
import com.qyflow.engine.graph.WorkflowSpec;
import com.qyflow.engine.runtime.ClusterRedisProperties;
import com.qyflow.engine.storage.JsonCodec;
import com.qyflow.engine.storage.WorkflowRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.stereotype.Service;
import org.springframework.transaction.event.TransactionalEventListener;

import java.time.Duration;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;

import static java.nio.charset.StandardCharsets.UTF_8;

@Service
public class RevisionCacheService {
    private static final Logger log = LoggerFactory.getLogger(RevisionCacheService.class);
    private static final String PREFIX = "qyflow:dsl:v1:";
    private static final String INVALIDATE_CHANNEL = PREFIX + "invalidate";

    public record Resolution(CompiledPlan plan, int revision, int originReads, boolean l1Hit) {}

    public record Overview(boolean enabled, boolean l1Enabled, boolean l2Enabled, long l1Bytes, long l1MaxBytes,
                           long l1Hits, long l1Misses, long l2Hits, long l2Misses, long coalescedCount, long originLoads) {}

    private record Lookup(String json, int originReads, boolean l1Hit) {}

    private static final class Flight {
        final CompletableFuture<String> result = new CompletableFuture<>();
        boolean fillL1;
        boolean fillL2;
    }

    private final CacheProperties properties;
    private final WorkflowRepository workflows;
    private final JsonCodec codec;
    private final GraphCompiler compiler;
    private final StringRedisTemplate redis;
    private final Cache<String, String> l1;
    private final Map<String, Flight> flights = new ConcurrentHashMap<>();
    private final Object[] locks = new Object[256];
    private final Semaphore originSlots;
    private final Timer metadata, origin, deserialize;
    private final Counter l1Hits, l1Misses, l2Hits, l2Misses, coalesced, l2Errors;

    public RevisionCacheService(CacheProperties properties, WorkflowRepository workflows, JsonCodec codec,
                                GraphCompiler compiler, ClusterRedisProperties cluster,
                                ObjectProvider<StringRedisTemplate> redis, ObjectProvider<RedisMessageListenerContainer> listeners,
                                MeterRegistry metrics) {
        this.properties = properties;
        this.workflows = workflows;
        this.codec = codec;
        this.compiler = compiler;
        this.redis = cluster.enabled() ? redis.getIfAvailable() : null;
        Arrays.setAll(locks, i -> new Object());
        originSlots = new Semaphore(properties.maxInflightLoads(), true);
        l1 = Caffeine.newBuilder().maximumWeight(properties.l1MaxBytes()).recordStats()
                .weigher((String key, String specJson) -> specJson.getBytes(UTF_8).length)
                .expireAfter(new Expiry<String, String>() {
                    @Override public long expireAfterCreate(String key, String value, long now) {
                        return ttl(properties.l1TtlSeconds()).toNanos();
                    }
                    @Override public long expireAfterUpdate(String key, String value, long now, long duration) {
                        return ttl(properties.l1TtlSeconds()).toNanos();
                    }
                    @Override public long expireAfterRead(String key, String value, long now, long duration) {
                        return duration;
                    }
                }).build();
        metadata = metrics.timer("qyflow.dsl.metadata");
        origin = metrics.timer("qyflow.dsl.origin");
        deserialize = metrics.timer("qyflow.dsl.deserialize");
        l1Hits = lookupCounter(metrics, "l1", "hit");
        l1Misses = lookupCounter(metrics, "l1", "miss");
        l2Hits = lookupCounter(metrics, "l2", "hit");
        l2Misses = lookupCounter(metrics, "l2", "miss");
        coalesced = metrics.counter("qyflow.dsl.cache.coalesced");
        l2Errors = metrics.counter("qyflow.dsl.cache.l2.errors");
        Gauge.builder("qyflow.dsl.cache.l1.bytes", this, RevisionCacheService::l1Bytes).register(metrics);
        // L1_L2 can enable Redis for an individual run even when the default mode skips L2.
        if (this.redis != null && properties.enabled()) {
            var container = listeners.getIfAvailable();
            if (container != null) {
                container.addMessageListener((message, pattern) -> evict(new String(message.getBody(), UTF_8)),
                        new ChannelTopic(INVALIDATE_CHANNEL));
            }
        }
    }

    public Resolution resolve(String workflowId, Integer revision, CacheMode requested) {
        int published = metadata.record(() -> workflows.publishedRevision(workflowId));
        int selected = revision == null ? published : revision;
        if (selected < 1) throw new IllegalArgumentException("Workflow has no published revision");
        CacheMode mode = requested == null ? CacheMode.DEFAULT : requested;
        Lookup lookup;
        if (!properties.enabled() || mode == CacheMode.DIRECT_DB) {
            lookup = new Lookup(loadOrigin(workflowId, selected), 1, false);
        } else {
            boolean useL1 = mode != CacheMode.DEFAULT || properties.l1Enabled();
            boolean useL2 = redis != null && (mode == CacheMode.L1_L2 || mode == CacheMode.DEFAULT && properties.l2Enabled());
            lookup = lookup(workflowId, selected, useL1, useL2);
        }
        CompiledPlan plan = deserialize.record(() -> compiler.compile(codec.read(lookup.json(), WorkflowSpec.class)));
        return new Resolution(plan, selected, lookup.originReads(), lookup.l1Hit());
    }

    private Lookup lookup(String workflowId, int revision, boolean useL1, boolean useL2) {
        String key = PREFIX + workflowId + ":" + revision;
        Object lock = lock(key);
        Flight flight;
        boolean leader;
        synchronized (lock) {
            if (useL1) {
                String cached = l1.getIfPresent(key);
                if (cached != null) {
                    l1Hits.increment();
                    return new Lookup(cached, 0, true);
                }
                l1Misses.increment();
            }
            if (useL2) {
                String cached = readL2(key);
                if (cached != null) {
                    l2Hits.increment();
                    if (useL1) l1.put(key, cached);
                    return new Lookup(cached, 0, false);
                }
                l2Misses.increment();
            }

            flight = flights.get(key);
            leader = flight == null;
            if (leader) {
                flight = new Flight();
                flights.put(key, flight);
            } else {
                coalesced.increment();
            }
            flight.fillL1 |= useL1;
            flight.fillL2 |= useL2;
        }
        if (leader) loadFlight(workflowId, revision, key, lock, flight);
        try {
            return new Lookup(flight.result.join(), leader ? 1 : 0, false);
        } catch (CompletionException ex) {
            if (ex.getCause() instanceof RuntimeException cause) throw cause;
            if (ex.getCause() instanceof Error cause) throw cause;
            throw ex;
        }
    }

    private void loadFlight(String workflowId, int revision, String key, Object lock, Flight flight) {
        try {
            String specJson;
            originSlots.acquire();
            try {
                specJson = loadOrigin(workflowId, revision);
            } finally {
                originSlots.release();
            }
            synchronized (lock) {
                // Invalidation detaches an older load so it cannot put its result back into the cache.
                if (flights.remove(key, flight)) {
                    if (flight.fillL1) l1.put(key, specJson);
                    if (flight.fillL2) writeL2(key, specJson);
                }
                flight.result.complete(specJson);
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            failFlight(key, lock, flight, new IllegalStateException("Interrupted while loading workflow revision", ex));
        } catch (RuntimeException | Error ex) {
            failFlight(key, lock, flight, ex);
        }
    }

    private void failFlight(String key, Object lock, Flight flight, Throwable failure) {
        synchronized (lock) {
            flights.remove(key, flight);
            flight.result.completeExceptionally(failure);
        }
    }

    private String loadOrigin(String id, int revision) {
        return origin.record(() -> workflows.revisionJson(id, revision));
    }

    private String readL2(String key) {
        try {
            return redis.opsForValue().get(key);
        } catch (DataAccessException ex) {
            recordL2Error(ex);
            return null;
        }
    }

    private void writeL2(String key, String json) {
        try {
            redis.opsForValue().set(key, json, ttl(properties.l2TtlSeconds()));
        } catch (DataAccessException ex) {
            recordL2Error(ex);
        }
    }

    @TransactionalEventListener
    public void invalidate(RevisionInvalidated event) {
        for (int revision : event.revisions()) {
            String key = PREFIX + event.workflowId() + ":" + revision;
            evict(key);
            if (redis != null && properties.enabled()) {
                try {
                    redis.delete(key);
                } catch (DataAccessException ex) {
                    recordL2Error(ex);
                }
                try {
                    redis.convertAndSend(INVALIDATE_CHANNEL, key);
                } catch (DataAccessException ex) {
                    recordL2Error(ex);
                }
            }
        }
    }

    public void evictLocal(String workflowId, int revision) {
        evict(PREFIX + workflowId + ":" + revision);
    }

    private void evict(String key) {
        synchronized (lock(key)) {
            l1.invalidate(key);
            flights.remove(key);
        }
    }

    private Object lock(String key) { return locks[Math.floorMod(key.hashCode(), locks.length)]; }

    private void recordL2Error(DataAccessException ex) {
        l2Errors.increment();
        log.debug("DSL cache Redis operation failed", ex);
    }

    private Duration ttl(long seconds) {
        double ratio = properties.ttlJitterRatio();
        double multiplier = ratio == 0 ? 1 : 1 + ThreadLocalRandom.current().nextDouble(-ratio, ratio);
        return Duration.ofMillis(Math.max(1, Math.round(seconds * 1000.0 * multiplier)));
    }

    private static Counter lookupCounter(MeterRegistry metrics, String layer, String result) {
        return metrics.counter("qyflow.dsl.cache.lookup", "layer", layer, "result", result);
    }

    private long l1Bytes() {
        l1.cleanUp();
        return l1.policy().eviction().orElseThrow().weightedSize().orElse(0);
    }

    public boolean redisAvailable() { return redis != null; }

    public Overview overview() {
        return new Overview(properties.enabled(), properties.l1Enabled(), properties.l2Enabled(), l1Bytes(),
                properties.l1MaxBytes(), (long) l1Hits.count(), (long) l1Misses.count(), (long) l2Hits.count(),
                (long) l2Misses.count(), (long) coalesced.count(), origin.count());
    }

    public Map<String, Object> legacyMetrics() {
        return Map.of("size", l1.estimatedSize(), "hits", (long) l1Hits.count(), "misses", (long) l1Misses.count(),
                "evictions", l1.stats().evictionCount());
    }
}
