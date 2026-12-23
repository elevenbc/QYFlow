package com.qyflow.engine.admission;

import com.qyflow.engine.runtime.Cancellation;
import com.qyflow.engine.runtime.ClusterRedisProperties;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.luaj.vm2.Globals;
import org.luaj.vm2.LuaTable;
import org.luaj.vm2.LuaValue;
import org.luaj.vm2.Varargs;
import org.luaj.vm2.lib.VarArgFunction;
import org.luaj.vm2.lib.jse.JsePlatform;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static com.qyflow.engine.admission.AdmissionRejectedException.Reason.*;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.*;

class RedisLuaAdmissionTest {
    @Test
    void scriptsEnforcePoolAndTenantLimitsAndReleaseBothSets() throws Exception {
        var redis = new LuaRedis();
        assertThat(redis.acquire("tenant-a", "a1", 1000, 2, 1)).isEqualTo(1);
        assertThat(redis.acquire("tenant-a", "a2", 1000, 2, 1)).isEqualTo(-1);
        assertThat(redis.acquire("tenant-b", "b1", 1000, 2, 1)).isEqualTo(1);
        assertThat(redis.acquire("tenant-c", "c1", 1000, 2, 1)).isZero();
        assertThat(redis.release("tenant-a", "a1")).isEqualTo(2);
        assertThat(redis.release("tenant-a", "a1")).isZero();
        assertThat(redis.acquire("tenant-a", "a2", 1000, 2, 1)).isEqualTo(1);
    }

    @Test
    void scriptsUseRedisTimeForExpiryPruningAndRenewal() throws Exception {
        var redis = new LuaRedis();
        assertThat(redis.acquire("tenant-a", "a1", 1000, 1, 1)).isEqualTo(1);
        assertThat(redis.score(LuaRedis.POOL, "a1")).isEqualTo(redis.now + 1000);
        assertThat(redis.expiry(LuaRedis.POOL)).isEqualTo(redis.now + 2000);
        assertThat(redis.expiry(LuaRedis.tenant("tenant-a"))).isEqualTo(redis.now + 2000);

        redis.now += 750;
        assertThat(redis.renew("tenant-a", "a1", 1000)).isEqualTo(1);
        assertThat(redis.score(LuaRedis.POOL, "a1")).isEqualTo(redis.now + 1000);
        assertThat(redis.score(LuaRedis.tenant("tenant-a"), "a1")).isEqualTo(redis.now + 1000);
        assertThat(redis.expiry(LuaRedis.POOL)).isEqualTo(redis.now + 2000);
        assertThat(redis.expiry(LuaRedis.tenant("tenant-a"))).isEqualTo(redis.now + 2000);
        redis.now += 999;
        assertThat(redis.acquire("tenant-a", "a2", 1000, 1, 1)).isZero();
        redis.now += 1;
        assertThat(redis.renew("tenant-a", "a1", 1000)).isZero();
        assertThat(redis.acquire("tenant-a", "a2", 1000, 1, 1)).isEqualTo(1);
        assertThat(redis.score(LuaRedis.POOL, "a1")).isNull();
        assertThat(redis.score(LuaRedis.tenant("tenant-a"), "a1")).isNull();
    }

    @Test
    void localAdmissionCapsTwentyConcurrentCallersAndLeavesNoLeases() throws Exception {
        var metrics = new SimpleMeterRegistry();
        var service = local(metrics, 15_000, 0);
        var start = new CountDownLatch(1);
        var decided = new CountDownLatch(20);
        var active = new AtomicInteger();
        var peak = new AtomicInteger();
        try (var threads = Executors.newFixedThreadPool(20)) {
            var results = new ArrayList<java.util.concurrent.Future<Boolean>>();
            for (int i = 0; i < 20; i++) {
                results.add(threads.submit(() -> {
                    start.await();
                    ModelAdmissionService.Lease lease;
                    try {
                        lease = service.acquire("pool", "tenant", new Cancellation());
                    } catch (AdmissionRejectedException ex) {
                        assertThat(ex.reason()).isEqualTo(POOL_EXHAUSTED);
                        decided.countDown();
                        return false;
                    }
                    try (lease) {
                        peak.accumulateAndGet(active.incrementAndGet(), Math::max);
                        decided.countDown();
                        assertThat(decided.await(5, TimeUnit.SECONDS)).isTrue();
                        active.decrementAndGet();
                        return true;
                    }
                }));
            }
            start.countDown();
            int admitted = 0;
            for (var result : results) if (result.get(6, TimeUnit.SECONDS)) admitted++;
            assertThat(admitted).isEqualTo(4);
            assertThat(peak.get()).isEqualTo(4);
            assertThat(service.overview().rejectedCount()).isEqualTo(16);
            assertThat(metrics.get("qyflow.admission.rejected").tag("reason", "pool_exhausted").counter().count()).isEqualTo(16);
            assertThat(service.overview().activeLeases()).isZero();
            assertThat(metrics.get("qyflow.admission.active.leases").gauge().value()).isZero();
        } finally {
            service.shutdown();
        }
    }

    @Test
    void localBoundedWaitTimesOutAndObservesCancellation() throws Exception {
        var metrics = new SimpleMeterRegistry();
        var service = local(metrics, 15_000, 0);
        service.updateLimits("pool", 1, 1, 100);
        try (var lease = service.acquire("pool", "tenant", new Cancellation());
             var threads = Executors.newSingleThreadExecutor()) {
            long before = System.nanoTime();
            assertThatThrownBy(() -> service.acquire("pool", "tenant", new Cancellation()))
                    .isInstanceOfSatisfying(AdmissionRejectedException.class, ex -> assertThat(ex.reason()).isEqualTo(WAIT_TIMEOUT));
            assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - before)).isBetween(90L, 2000L);

            service.updateLimits("pool", 1, 1, 5000);
            var cancellation = new Cancellation();
            var started = new CountDownLatch(1);
            var waiting = threads.submit(() -> {
                started.countDown();
                return service.acquire("pool", "tenant", cancellation);
            });
            assertThat(started.await(1, TimeUnit.SECONDS)).isTrue();
            Thread.sleep(30);
            cancellation.cancel();
            assertThatThrownBy(() -> waiting.get(1, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class).hasCauseInstanceOf(CancellationException.class);
            assertThat(service.overview().waitTimeoutCount()).isEqualTo(1);
            assertThat(service.overview().rejectedCount()).isEqualTo(1);
        } finally {
            service.shutdown();
        }
        assertThat(service.overview().activeLeases()).isZero();
    }

    @Test
    void heartbeatKeepsLocalLeasePastOriginalExpiryUntilRelease() throws Exception {
        var service = local(new SimpleMeterRegistry(), 1800, 0);
        service.updateLimits("pool", 1, 1, 0);
        try {
            try (var lease = service.acquire("pool", "tenant", new Cancellation())) {
                Thread.sleep(1900);
                assertThatThrownBy(() -> service.acquire("pool", "tenant", new Cancellation()))
                        .isInstanceOfSatisfying(AdmissionRejectedException.class, ex -> assertThat(ex.reason()).isEqualTo(POOL_EXHAUSTED));
            }
            try (var next = service.acquire("pool", "tenant", new Cancellation())) {
                assertThat(service.overview().activeLeases()).isEqualTo(1);
            }
            assertThat(service.overview().activeLeases()).isZero();
        } finally {
            service.shutdown();
        }
    }

    @Test
    void redisUnavailableFailsClosedOrUsesExplicitLocalFallback() throws Exception {
        for (boolean failClosed : new boolean[]{true, false}) {
            var properties = new AdmissionProperties(null, 1, 1, 15_000, 0, 10, failClosed, Map.of());
            var service = new ModelAdmissionService(properties, new ClusterRedisProperties(true),
                    (StringRedisTemplate) null, new SimpleMeterRegistry());
            try {
                assertThat(service.overview().mode()).isEqualTo("redis");
                if (failClosed) {
                    assertThatThrownBy(() -> service.acquire("pool", "tenant", new Cancellation()))
                            .isInstanceOfSatisfying(AdmissionRejectedException.class, ex -> assertThat(ex.reason()).isEqualTo(REDIS_UNAVAILABLE));
                    assertThat(service.overview().admittedCount()).isZero();
                } else {
                    try (var lease = service.acquire("pool", "tenant", new Cancellation())) {
                        assertThat(service.overview().admittedCount()).isEqualTo(1);
                    }
                }
                assertThat(service.overview().activeLeases()).isZero();
            } finally {
                service.shutdown();
            }
        }
    }

    private static ModelAdmissionService local(SimpleMeterRegistry metrics, long ttl, long wait) {
        return new ModelAdmissionService(new AdmissionProperties(AdmissionProperties.Mode.LOCAL, 4, 4, ttl, wait,
                10, true, Map.of()), new ClusterRedisProperties(false), (StringRedisTemplate) null, metrics);
    }

    private static final class LuaRedis {
        private static final String POOL = "qyflow:admission:v1:{pool}:leases";
        private final Globals globals = JsePlatform.standardGlobals();
        private final Map<String, Map<String, Long>> sets = new HashMap<>();
        private final Map<String, Long> expirations = new HashMap<>();
        private long now = 1_765_000_000_123L;

        LuaRedis() {
            LuaTable redis = new LuaTable();
            redis.set("call", new VarArgFunction() {
                @Override public Varargs invoke(Varargs args) { return LuaRedis.this.call(args); }
            });
            globals.set("redis", redis);
        }

        int acquire(String tenant, String id, int ttl, int poolLimit, int tenantLimit) throws IOException {
            return script("acquire_lease", tenant, id, Integer.toString(ttl),
                    Integer.toString(poolLimit), Integer.toString(tenantLimit));
        }

        int renew(String tenant, String id, int ttl) throws IOException {
            return script("renew_lease", tenant, id, Integer.toString(ttl));
        }

        int release(String tenant, String id) throws IOException { return script("release_lease", tenant, id); }

        private static String tenant(String id) { return "qyflow:admission:v1:{pool}:tenant:" + id; }

        Long score(String key, String member) { return zset(key).get(member); }

        Long expiry(String key) { return expirations.get(key); }

        private int script(String file, String tenant, String... args) throws IOException {
            globals.set("KEYS", table(POOL, tenant(tenant)));
            globals.set("ARGV", table(args));
            String source = new ClassPathResource("lua/" + file + ".lua").getContentAsString(UTF_8);
            return globals.load(source, file).call().checkint();
        }

        private static LuaTable table(String... values) {
            var result = new LuaTable();
            for (int i = 0; i < values.length; i++) result.set(i + 1, values[i]);
            return result;
        }

        private Map<String, Long> zset(String key) {
            if (expirations.getOrDefault(key, Long.MAX_VALUE) <= now) {
                sets.remove(key);
                expirations.remove(key);
            }
            return sets.computeIfAbsent(key, ignored -> new HashMap<>());
        }

        private LuaValue call(Varargs args) {
            String command = args.checkjstring(1);
            String key = args.optjstring(2, "");
            return switch (command) {
                case "TIME" -> table(Long.toString(now / 1000), Long.toString((now % 1000) * 1000));
                case "ZREMRANGEBYSCORE" -> {
                    assertThat(args.checkjstring(3)).isEqualTo("-inf");
                    long maximum = args.checklong(4);
                    var set = zset(key);
                    int size = set.size();
                    set.values().removeIf(score -> score <= maximum);
                    yield LuaValue.valueOf(size - set.size());
                }
                case "ZCARD" -> LuaValue.valueOf(zset(key).size());
                case "ZADD" -> LuaValue.valueOf(zset(key).put(args.checkjstring(4), args.checklong(3)) == null ? 1 : 0);
                case "ZSCORE" -> {
                    Long score = score(key, args.checkjstring(3));
                    yield score == null ? LuaValue.FALSE : LuaValue.valueOf(score.toString());
                }
                case "ZREM" -> LuaValue.valueOf(zset(key).remove(args.checkjstring(3)) == null ? 0 : 1);
                case "PEXPIRE" -> {
                    expirations.put(key, now + args.checklong(3));
                    yield LuaValue.ONE;
                }
                default -> throw new AssertionError("Unexpected Redis command: " + command);
            };
        }
    }
}
