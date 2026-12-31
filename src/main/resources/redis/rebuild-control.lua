-- KEYS[1]: persistent authoritative control record.
-- ARGV: action, candidate generation, owner token, lease duration in milliseconds.
local key = KEYS[1]
local action, candidate, token, ttl = ARGV[1], ARGV[2], ARGV[3], tonumber(ARGV[4])
local raw = redis.call('GET', key)
local status, generation, owner, expiresAt

if raw then
    status, generation, owner, expiresAt = string.match(raw, '^(%a+)|([%w_-]+)|([%w-]*)|(%d+)$')
    expiresAt = tonumber(expiresAt)
    if not generation or #generation > 64 or generation == 'v1' or not expiresAt
        or expiresAt > 9007199254740991
        or (status ~= 'rebuilding' and status ~= 'ready')
        or (owner == '' and expiresAt ~= 0)
        or (owner ~= '' and (status ~= 'rebuilding' or expiresAt == 0
            or not string.match(owner, '^%x%x%x%x%x%x%x%x%-%x%x%x%x%-%x%x%x%x%-%x%x%x%x%-%x%x%x%x%x%x%x%x%x%x%x%x$'))) then
        return redis.error_reply('Invalid aggregate rebuild control record')
    end
end

local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local live = status == 'rebuilding' and owner ~= '' and expiresAt > now
-- Reuse this predicate inside the candidate write and promotion scripts, before any mutation.
local owns = live and generation == candidate and owner == token

if action == 'inspect' then
    if not raw then
        return 'missing'
    end
    if status == 'rebuilding' and not live then
        return 'rebuilding|' .. generation .. '||0'
    end
    return raw
end

local nextRecord
if action == 'acquire' or action == 'renew' then
    if not ttl or ttl < 1 or ttl > 600000 or ttl ~= math.floor(ttl) then
        return redis.error_reply('Invalid aggregate rebuild lease duration')
    end
    if action == 'acquire' then
        if live or candidate == generation then return '0' end
    elseif not owns then
        return '0'
    end
    nextRecord = 'rebuilding|' .. candidate .. '|' .. token .. '|' .. string.format('%.0f', now + ttl)
elseif action == 'release' or action == 'ready' then
    if not owns then return '0' end
    local nextStatus = action == 'ready' and 'ready' or 'rebuilding'
    nextRecord = nextStatus .. '|' .. generation .. '||0'
else
    return redis.error_reply('Unknown aggregate rebuild control action')
end

-- One mutation commits status, candidate and lease together. SET also removes any key TTL.
redis.call('SET', key, nextRecord)
return '1'
