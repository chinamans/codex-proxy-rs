-- 每条在途请求只操作自身的随机 token；旧执行不能释放或延长后来的同名绑定
local clock = redis.call('TIME')
local now = clock[1] * 1000 + math.floor(clock[2] / 1000)
if redis.call('HGET', KEYS[1], 'route') ~= ARGV[3] then return 0 end
redis.call('ZREMRANGEBYSCORE', KEYS[2], '-inf', now)
if not redis.call('ZSCORE', KEYS[2], ARGV[2]) then return 0 end
if ARGV[4] == 'release' then
    redis.call('ZREM', KEYS[2], ARGV[2])
else
    redis.call('ZADD', KEYS[2], now + tonumber(ARGV[5]), ARGV[2])
end
local idle = tonumber(redis.call('HGET', KEYS[1], 'idle'))
local newest = redis.call('ZRANGE', KEYS[2], -1, -1, 'WITHSCORES')
local until_ms = now + idle
if #newest > 0 then
    local active_until = tonumber(newest[2])
    until_ms = active_until + idle
    redis.call('PEXPIRE', KEYS[2], active_until - now)
elseif idle == 0 then
    redis.call('DEL', KEYS[1])
    if KEYS[3] then redis.call('ZREM', KEYS[3], ARGV[1]) end
    return 1
end
local remaining = until_ms - now
redis.call('PEXPIRE', KEYS[1], remaining)
if KEYS[3] then
    redis.call('ZADD', KEYS[3], until_ms, ARGV[1])
    if redis.call('PTTL', KEYS[3]) < remaining then redis.call('PEXPIRE', KEYS[3], remaining) end
end
return 1
