local time = redis.call('TIME')
local nowMs = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local ttlMs = tonumber(ARGV[2])
local poolScore = redis.call('ZSCORE', KEYS[1], ARGV[1])
local tenantScore = redis.call('ZSCORE', KEYS[2], ARGV[1])
if not poolScore or not tenantScore or tonumber(poolScore) <= nowMs or tonumber(tenantScore) <= nowMs then
    return 0
end

redis.call('ZADD', KEYS[1], nowMs + ttlMs, ARGV[1])
redis.call('ZADD', KEYS[2], nowMs + ttlMs, ARGV[1])
redis.call('PEXPIRE', KEYS[1], ttlMs * 2)
redis.call('PEXPIRE', KEYS[2], ttlMs * 2)
return 1
