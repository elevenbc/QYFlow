local poolRemoved = redis.call('ZREM', KEYS[1], ARGV[1])
local tenantRemoved = redis.call('ZREM', KEYS[2], ARGV[1])
return poolRemoved + tenantRemoved
