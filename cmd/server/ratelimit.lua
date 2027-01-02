-- One decision for all replicas. Store a virtual arrival time per bucket.
-- A burst can move the clock ahead by up to burst * interval milliseconds.
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local arrivals, expires = {}, {}
for i, key in ipairs(KEYS) do
    local interval, burst = tonumber(ARGV[i*2-1]), tonumber(ARGV[i*2])
    local row = redis.call('HMGET', key, 'next', 'strikes', 'reset', 'blocked')
    local blocked = tonumber(row[4] or 0)
    if blocked > now then return {i, blocked - now, 1} end

    local arrival = math.max(now, tonumber(row[1] or 0))
    local reset = tonumber(row[3] or 0)
    local wait = arrival - (burst - 1) * interval - now
    if wait > 0 then
        -- Three over-limit attempts inside ten seconds trigger a fixed
        -- cooldown. Further requests cannot extend that deadline.
        local strikes = 1
        if reset > now then
            strikes = tonumber(row[2]) + 1
        else
            reset = now + 10000
        end
        if strikes >= 3 then
            redis.call('HSET', key, 'blocked', now + 15000)
            redis.call('PEXPIRE', key, 15000)
            return {i, 15000, 1}
        end
        redis.call('HSET', key, 'strikes', strikes, 'reset', reset)
        redis.call('PEXPIRE', key, math.max(reset, arrival) - now)
        return {i, wait, 0}
    end

    arrivals[i] = arrival + interval
    expires[i] = math.max(reset, arrivals[i]) - now
end

-- Only accepted requests spend quota. A blocked session cannot exhaust
-- the IP allowance of unrelated customers behind the same proxy.
for i, key in ipairs(KEYS) do
    redis.call('HSET', key, 'next', arrivals[i])
    redis.call('PEXPIRE', key, expires[i])
end
return {0, 0, 0}
