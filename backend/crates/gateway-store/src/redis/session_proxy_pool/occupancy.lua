-- 观察不会刷新会话或占位
local clock = redis.call('TIME')
local now = clock[1] * 1000 + math.floor(clock[2] / 1000)
local counts = {}
for _, key in ipairs(KEYS) do
    redis.call('ZREMRANGEBYSCORE', key, '-inf', now)
    counts[#counts + 1] = redis.call('ZCARD', key)
end
return counts
