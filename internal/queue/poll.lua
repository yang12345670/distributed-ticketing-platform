local waiting, heartbeat, active, bucket, latency = unpack(KEYS)
local token, limit, rate = ARGV[1], tonumber(ARGV[2]), tonumber(ARGV[3])
local t = redis.call('TIME')
local now = t[1]*1000 + math.floor(t[2]/1000)
local duration = tonumber(ARGV[4])
local lease = now + duration
local maxInterval = math.max(math.min(30000, math.floor(duration*0.6)), math.floor(duration/2))
local idleSeconds = math.max(90, math.ceil(duration/1000) + 30)

-- Bound the cost of a poll after mass disconnects. Stale entries beyond
-- this batch may temporarily overstate depth but can never be admitted.
local function sweep(key, linked)
    local expired = redis.call('ZRANGEBYSCORE', key, '-inf', now, 'LIMIT', 0, 128)
    if #expired > 0 then
        redis.call('ZREM', key, unpack(expired))
        if linked then redis.call('ZREM', linked, unpack(expired)) end
    end
end

local function live(key, member)
    local untilMs = redis.call('ZSCORE', key, member)
    return untilMs and tonumber(untilMs) > now
end

-- Spread renewal times as the room grows. At peak population the
-- default admission lease retains at least 8 seconds of headroom.
local function interval(n)
    return 5000 + math.floor((maxInterval - 5000)*math.min(1, math.max(0, n - 1000)/112000))
end
-- A renewal at capacity cannot advance the FIFO if the last sweep in
-- this millisecond already removed all expired leases. Recheck capacity
-- so an intervening Leave immediately makes a slot available.
local previous = redis.call('ZSCORE', active, token)
local renewing = previous and tonumber(previous) > now
if renewing and redis.call('ZCARD', active) >= limit and
   tonumber(redis.call('HGET', bucket, 'swept')) == now then
    redis.call('ZADD', active, lease, token)
    return {1, 0, redis.call('ZCARD', waiting), interval(limit)}
end
sweep(active)
sweep(heartbeat, waiting)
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
local activeCount = redis.call('ZCARD', active)
local free = limit - activeCount
local renewMs = interval(activeCount)
if free <= 0 and renewing then
    redis.call('HSET', bucket, 'swept', now)
end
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
for i = 1,4 do redis.call('EXPIRE', KEYS[i], idleSeconds) end

if renewing then return {1, 0, depth, renewMs} end
local rank = redis.call('ZRANK', waiting, token)
if not rank then return {1, 0, depth, renewMs} end
local retry = math.min(4000, math.max(1000, math.ceil(1000*(rank+1)/rate)))
-- When full, distant waiters can back off without delaying the front.
if free <= 0 and rank >= 1000 then
    -- Waiting heartbeats always expire in 45 seconds, regardless of the
    -- active lease. Leave the front thousand on the normal polling path.
    local step = math.max(1, math.floor(duration/20000))
    retry = math.min(30000, maxInterval, math.max(retry, 1000 + step * rank))
end
return {0, rank+1, depth, retry}
