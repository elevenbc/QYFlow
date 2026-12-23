package com.qyflow.engine.admission;

interface LeaseBackend {
    enum Result { ADMITTED, POOL_EXHAUSTED, TENANT_EXHAUSTED }

    record Key(String pool, String tenant, String leaseId) {}

    Result acquire(Key key, long ttlMs, int poolLimit, int tenantLimit);

    boolean renew(Key key, long ttlMs);

    void release(Key key);
}
