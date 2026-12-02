-- 候选代理与保留出口的键全部由调用者声明，只有前 selectable 个可用于新会话
local clock = redis.call('TIME')
local now = clock[1] * 1000 + math.floor(clock[2] / 1000)
local member, token = ARGV[1], ARGV[2]
local active_ms, idle_ms = tonumber(ARGV[3]), tonumber(ARGV[4])
local limit, fixed, selectable = tonumber(ARGV[5]), ARGV[6], tonumber(ARGV[7])
-- 每个代理键对应一对参数：稳定 ID 和本次快照中连接地址的摘要
local function descriptor(i)
    local arg = 8 + (i - 3) * 2
    return ARGV[arg], ARGV[arg + 1]
end
if #ARGV ~= 8 + (#KEYS - 2) * 2 then return redis.error_reply('invalid session proxy descriptors') end
local route = redis.call('HGET', KEYS[1], 'route')
-- 连接本地增量只允许认领原绑定。必须在清除候选、创建绑定或刷新租约之前判定。
local expected = ARGV[#ARGV]
if expected and expected ~= '' and route ~= expected then return {'conflict', ''} end
local proxy_key, new_endpoint
if route then
    if fixed ~= '' and route ~= 'p:' .. fixed then return {'conflict', ''} end
    if route ~= 'direct' then
        if string.sub(route, 1, 2) ~= 'p:' then return redis.error_reply('invalid session proxy route') end
        local id = string.sub(route, 3)
        for i = 3, #KEYS do
            local candidate, endpoint = descriptor(i)
            if candidate == id then
                -- 拒绝发生在任何写入之前，保持原绑定、在途 token 和空闲截止时间
                if redis.call('HGET', KEYS[1], 'endpoint') ~= endpoint then return {'unavailable', ''} end
                proxy_key = KEYS[i]
                break
            end
        end
        if not proxy_key then return {'original', id} end
    end
else
    for n = 1, selectable do
        local key = KEYS[n + 2]
        redis.call('ZREMRANGEBYSCORE', key, '-inf', now)
        if redis.call('ZCARD', key) < limit then
            local id, endpoint = descriptor(n + 2)
            proxy_key, route, new_endpoint = key, 'p:' .. id, endpoint
            break
        end
    end
    if not route then
        if fixed ~= '' then return {'full', ''} end
        route = 'direct'
    end
    redis.call('DEL', KEYS[2])
end

redis.call('ZREMRANGEBYSCORE', KEYS[2], '-inf', now)
redis.call('ZADD', KEYS[2], now + active_ms, token)
local newest = tonumber(redis.call('ZRANGE', KEYS[2], -1, -1, 'WITHSCORES')[2])
local remaining = newest - now + idle_ms
redis.call('HSET', KEYS[1], 'route', route, 'idle', idle_ms)
if new_endpoint then redis.call('HSET', KEYS[1], 'endpoint', new_endpoint) end
redis.call('PEXPIRE', KEYS[1], remaining)
redis.call('PEXPIRE', KEYS[2], newest - now)
if proxy_key then
    redis.call('ZADD', proxy_key, newest + idle_ms, member)
    -- 缩短一个会话的有效期不能提前删除这个代理上的其他会话
    if redis.call('PTTL', proxy_key) < remaining then redis.call('PEXPIRE', proxy_key, remaining) end
end
return {'ok', route}
