-- KEYS[1]: persistent authoritative control record. KEYS[2]: generation-fenced offset outcomes.
-- ARGV: action, candidate generation, owner token, lease duration in milliseconds.
local key = KEYS[1]
local action, candidate, token, ttl = ARGV[1], ARGV[2], ARGV[3], tonumber(ARGV[4])
local raw = redis.call('GET', key)
local status, generation, owner, expiresAt

if raw then
    status, generation, owner, expiresAt = string.match(raw, '^(%a+)|([%w_-]+)|([%w-]*)|(%d+)$')
    local expiryText = expiresAt
    expiresAt = tonumber(expiresAt)
    if not generation or #generation > 64 or generation == 'v1' or not expiresAt
        or expiresAt > 9007199254740991
        or (status ~= 'rebuilding' and status ~= 'ready')
        or (owner == '' and expiryText ~= '0')
        or (owner ~= '' and (status ~= 'rebuilding' or expiresAt == 0
            or owner ~= string.lower(owner) or not string.match(owner, '^%x%x%x%x%x%x%x%x%-%x%x%x%x%-%x%x%x%x%-%x%x%x%x%-%x%x%x%x%x%x%x%x%x%x%x%x$'))) then
        return redis.error_reply('Invalid aggregate rebuild control record')
    end
end

local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local live = status == 'rebuilding' and owner ~= '' and expiresAt > now
local deadline
if live then
    if redis.call('HGET', KEYS[2], 'generation') ~= generation then
        return redis.error_reply('Missing or inconsistent rebuild offset state')
    end
    deadline = tonumber(redis.call('HGET', KEYS[2], 'deadline'))
    if not deadline or deadline > 9007199254740991 then
        return redis.error_reply('Invalid aggregate rebuild deadline')
    end
    live = deadline > now
end
-- Reuse this predicate inside the candidate write and promotion scripts, before any mutation.
local owns = live and generation == candidate and owner == token

if action == 'inspect' then
    if not raw then
        return 'missing'
    end
    if status == 'ready' and redis.call('HGET', KEYS[2], 'generation') ~= generation then
        return redis.error_reply('Missing or inconsistent aggregate offset state')
    end
    if status == 'ready' then
        local admissionType = redis.call('HGET', KEYS[2], 'admission-type') or ''
        if admissionType ~= '' and admissionType ~= 'CreateTime' and admissionType ~= 'LogAppendTime' then
            return redis.error_reply('Invalid ready aggregate admission timestamp type')
        end
        return raw .. '|' .. admissionType
    end
    if status == 'rebuilding' and not live then
        return 'rebuilding|' .. generation .. '||0'
    end
    return raw
end

local nextRecord
if action == 'acquire' or action == 'recover' or action == 'renew' then
    if not ttl or ttl < 1 or ttl > 600000 or ttl ~= math.floor(ttl) then
        return redis.error_reply('Invalid aggregate rebuild lease duration')
    end
    if action == 'acquire' or action == 'recover' then
        if action == 'recover' and status == 'ready' then return '0' end
        if live or candidate == generation then return '0' end
    elseif not owns then
        return '0'
    end
    if action ~= 'renew' then
        deadline = now + 600000
    end
    nextRecord = 'rebuilding|' .. candidate .. '|' .. token .. '|'
        .. string.format('%.0f', math.min(now + ttl, deadline))
elseif action == 'invalidate' then
    if status ~= 'ready' or (candidate ~= '' and candidate ~= generation) then return '0' end
    nextRecord = 'rebuilding|' .. generation .. '||0'
elseif action == 'release' or action == 'ready' or action == 'promote' then
    if not owns then return '0' end
    local nextStatus = action == 'release' and 'rebuilding' or 'ready'
    nextRecord = nextStatus .. '|' .. generation .. '||0'
else
    return redis.error_reply('Unknown aggregate rebuild control action')
end

if action == 'promote' then
    local fields = {'admission-type', ARGV[5]}
    for i = 6, #ARGV, 2 do
        fields[#fields + 1] = ARGV[i]
        fields[#fields + 1] = ARGV[i + 1]
    end
    if #fields <= 2 or redis.call('HGET', KEYS[2], 'generation') ~= generation then
        return redis.error_reply('Invalid replay offset state')
    end
    if not redis.acl_check_cmd('HSET', KEYS[2], unpack(fields))
        or not redis.acl_check_cmd('SET', key, nextRecord) then
        return redis.error_reply('NOPERM Replay promotion denied')
    end
    redis.call('HSET', KEYS[2], unpack(fields))
end

if action == 'acquire' or action == 'recover' then
    -- Only the newly acquired generation can subsequently write this shared hash.
    if not redis.acl_check_cmd('DEL', KEYS[2])
        or not redis.acl_check_cmd('HSET', KEYS[2], 'generation', candidate, 'deadline', string.format('%.0f', deadline))
        or not redis.acl_check_cmd('SET', key, nextRecord) then
        return redis.error_reply('NOPERM Rebuild acquisition denied')
    end
    redis.call('DEL', KEYS[2])
    redis.call('HSET', KEYS[2], 'generation', candidate, 'deadline', string.format('%.0f', deadline))
end

-- One mutation commits status, candidate and lease together. SET also removes any key TTL.
redis.call('SET', key, nextRecord)
return '1'
