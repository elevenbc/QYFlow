local time = redis.call('TIME')
local nowMs = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local ttlMs = tonumber(ARGV[2])

redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', nowMs)
redis.call('ZREMRANGEBYSCORE', KEYS[2], '-inf', nowMs)
if redis.call('ZCARD', KEYS[1]) >= tonumber(ARGV[3]) then
    return 0
end
if redis.call('ZCARD', KEYS[2]) >= tonumber(ARGV[4]) then
    return -1
end

redis.call('ZADD', KEYS[1], nowMs + ttlMs, ARGV[1])
redis.call('ZADD', KEYS[2], nowMs + ttlMs, ARGV[1])
redis.call('PEXPIRE', KEYS[1], ttlMs * 2)
redis.call('PEXPIRE', KEYS[2], ttlMs * 2)
return 1
