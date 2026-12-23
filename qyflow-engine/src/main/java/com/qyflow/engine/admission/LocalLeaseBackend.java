package com.qyflow.engine.admission;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

final class LocalLeaseBackend implements LeaseBackend {
    private record Entry(String tenant, long deadline) {}

    private final Map<String, Map<String, Entry>> pools = new HashMap<>();

    @Override
    public synchronized Result acquire(Key key, long ttlMs, int poolLimit, int tenantLimit) {
        if (poolLimit == 0) return Result.POOL_EXHAUSTED;
        long now = System.nanoTime();
        Map<String, Entry> leases = pools.computeIfAbsent(key.pool(), pool -> new HashMap<>());
        leases.values().removeIf(entry -> entry.deadline() - now <= 0);
        if (leases.size() >= poolLimit) return Result.POOL_EXHAUSTED;
        if (leases.values().stream().filter(entry -> entry.tenant().equals(key.tenant())).count() >= tenantLimit) {
            if (leases.isEmpty()) pools.remove(key.pool());
            return Result.TENANT_EXHAUSTED;
        }
        leases.put(key.leaseId(), new Entry(key.tenant(), now + TimeUnit.MILLISECONDS.toNanos(ttlMs)));
        return Result.ADMITTED;
    }

    @Override
    public synchronized boolean renew(Key key, long ttlMs) {
        Map<String, Entry> leases = pools.get(key.pool());
        Entry entry = leases == null ? null : leases.get(key.leaseId());
        if (entry == null) return false;
        long now = System.nanoTime();
        if (entry.deadline() - now <= 0) {
            release(key);
            return false;
        }
        leases.put(key.leaseId(), new Entry(key.tenant(), now + TimeUnit.MILLISECONDS.toNanos(ttlMs)));
        return true;
    }

    @Override
    public synchronized void release(Key key) {
        Map<String, Entry> leases = pools.get(key.pool());
        if (leases == null) return;
        leases.remove(key.leaseId());
        if (leases.isEmpty()) pools.remove(key.pool());
    }
}
