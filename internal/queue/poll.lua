local waiting, heartbeat, active, bucket, latency = unpack(KEYS)
local token, limit, rate = ARGV[1], tonumber(ARGV[2]), tonumber(ARGV[3])
local t = redis.call('TIME')
local now = t[1]*1000 + math.floor(t[2]/1000)
local lease = now + 20000

-- Bound the cost of a poll after mass disconnects. Stale entries beyond
-- this batch may temporarily overstate depth but can never be admitted.
local function sweep(key, linked)
    local expired = redis.call('ZRANGEBYSCORE', key, '-inf', now, 'LIMIT', 0, 128)
    if #expired > 0 then
        redis.call('ZREM', key, unpack(expired))
        if linked then redis.call('ZREM', linked, unpack(expired)) end
    end
end
sweep(active)
sweep(heartbeat, waiting)

local function live(key, member)
    local untilMs = redis.call('ZSCORE', key, member)
    return untilMs and tonumber(untilMs) > now
end

local previous = redis.call('ZSCORE', active, token)
local renewing = previous and tonumber(previous) > now
if renewing then
    redis.call('ZADD', active, lease, token)
else
    if previous then redis.call('ZREM', active, token) end
    if not live(heartbeat, token) or not redis.call('ZSCORE', waiting, token) then
        local seq = redis.call('HINCRBY', bucket, 'sequence', 1)
        redis.call('ZADD', waiting, seq, token)
    end
    redis.call('ZADD', heartbeat, now + 45000, token)
end

-- Throttle on either reservation latency above 100 ms or a backlog larger
-- than the room. Preserve at least 10% throughput so recovery can be observed.
local depth = redis.call('ZCARD', waiting)
local ms = tonumber(redis.call('GET', latency) or 0)
local pressure = (100 / math.max(100, ms)) * (limit / math.max(limit, depth))
rate = rate * math.max(0.1, pressure)
-- When the room is full an arriving poll cannot spend tokens. Defer
-- refilling the bucket until capacity opens, using elapsed server time.
-- The next refill is still capped at one burst at the then-current rate.
local free = limit - redis.call('ZCARD', active)
if free > 0 and depth > 0 then
    local burst = math.max(1, math.floor(rate))
    local state = redis.call('HMGET', bucket, 'tokens', 'last')
    local elapsed = math.max(0, now - tonumber(state[2] or now))
    local tokens = math.min(burst, tonumber(state[1] or burst) + rate*elapsed/1000)

    -- Any caller can advance the FIFO. Reserve leases for clients at the front
    -- so a fast poller can't jump the queue. Check heartbeat again in case the
    -- sweep above hit its batch limit.
    local slots = math.min(free, math.floor(tokens))
    for i = 1, math.min(depth,128) do
        if slots <= 0 then break end
        local head = redis.call('ZPOPMIN', waiting)[1]
        if live(heartbeat, head) then
            redis.call('ZADD', active, lease, head)
            slots = slots - 1
            tokens = tokens - 1
        end
        redis.call('ZREM', heartbeat, head)
        depth = depth - 1
    end
    redis.call('HSET', bucket, 'tokens', tokens, 'last', now)
end
-- Discard idle room state even if polling ceases altogether.
for i = 1,4 do redis.call('EXPIRE', KEYS[i], 90) end

if renewing then return {1, 0, depth, 5000} end
local rank = redis.call('ZRANK', waiting, token)
if not rank then return {1, 0, depth, 5000} end
local retry = math.min(4000, math.max(1000, math.ceil(1000*(rank+1)/rate)))
return {0, rank+1, depth, retry}
