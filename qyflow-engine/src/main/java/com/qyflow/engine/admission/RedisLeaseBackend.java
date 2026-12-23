package com.qyflow.engine.admission;

import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.util.List;

final class RedisLeaseBackend implements LeaseBackend {
    private static final DefaultRedisScript<Long> ACQUIRE = script("acquire_lease");
    private static final DefaultRedisScript<Long> RENEW = script("renew_lease");
    private static final DefaultRedisScript<Long> RELEASE = script("release_lease");

    private final StringRedisTemplate redis;

    RedisLeaseBackend(StringRedisTemplate redis) {
        this.redis = redis;
    }

    @Override
    public Result acquire(Key key, long ttlMs, int poolLimit, int tenantLimit) {
        long result = execute(ACQUIRE, key, key.leaseId(), Long.toString(ttlMs),
                Integer.toString(poolLimit), Integer.toString(tenantLimit));
        if (result == 1) return Result.ADMITTED;
        if (result == 0) return Result.POOL_EXHAUSTED;
        if (result == -1) return Result.TENANT_EXHAUSTED;
        throw new DataAccessResourceFailureException("Unexpected Redis lease result: " + result);
    }

    @Override
    public boolean renew(Key key, long ttlMs) {
        return execute(RENEW, key, key.leaseId(), Long.toString(ttlMs)) == 1;
    }

    @Override
    public void release(Key key) {
        execute(RELEASE, key, key.leaseId());
    }

    private long execute(DefaultRedisScript<Long> script, Key key, String... args) {
        if (redis == null) throw new DataAccessResourceFailureException("Redis admission is unavailable");
        String prefix = "qyflow:admission:v1:{" + key.pool() + "}";
        Long result = redis.execute(script, List.of(prefix + ":leases", prefix + ":tenant:" + key.tenant()), (Object[]) args);
        if (result == null) throw new DataAccessResourceFailureException("Redis lease script returned no result");
        return result;
    }

    private static DefaultRedisScript<Long> script(String name) {
        var script = new DefaultRedisScript<Long>();
        script.setLocation(new ClassPathResource("lua/" + name + ".lua"));
        script.setResultType(Long.class);
        return script;
    }
}
