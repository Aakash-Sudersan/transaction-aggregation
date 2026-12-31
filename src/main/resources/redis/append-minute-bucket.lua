local currency, amount, ingested_at, offset, bucket_expires_at, marker_expires_at, fingerprint,
    role, generation, token, skip, partition, record_offset, admission_ms = unpack(ARGV)

if role ~= 'storage' then
    if generation == 'v1' then return 4 end
    local raw = redis.call('GET', KEYS[4])
    local offset_state = KEYS[6] or KEYS[5]
    if role == 'active' then
        if raw ~= 'ready|' .. generation .. '||0' then return 4 end
    elseif role == 'candidate' then
        if not raw then return 4 end
        local status, current, owner, expiry = string.match(raw, '^(%a+)|([%w_-]+)|([%w-]*)|(%d+)$')
        expiry = tonumber(expiry)
        if status ~= 'rebuilding' or current ~= generation or owner ~= token
            or not expiry or expiry > 9007199254740991 then return 4 end
        local time = redis.call('TIME')
        local now = time[1] * 1000 + math.floor(time[2] / 1000)
        if expiry <= now then return 4 end
        local deadline = tonumber(redis.call('HGET', offset_state, 'deadline'))
        if not deadline or deadline > 9007199254740991 or deadline <= now then return 4 end
    else
        return redis.error_reply('Invalid aggregate write role')
    end
    if redis.call('HGET', offset_state, 'generation') ~= generation then
        return redis.error_reply('Missing or inconsistent aggregate offset state')
    end
end
local record_aware = partition and partition ~= '-1'
local writes = {}
local function apply_writes()
    for _, write in ipairs(writes) do
        if not redis.acl_check_cmd(unpack(write)) then
            return redis.error_reply('NOPERM Aggregate write denied for ' .. write[1])
        end
    end
    for _, write in ipairs(writes) do redis.call(unpack(write)) end
    return 1
end

local function incompatible()
    if role == 'active' then
        local unavailable = 'rebuilding|' .. generation .. '||0'
        if not redis.acl_check_cmd('SET', KEYS[4], unavailable) then
            return redis.error_reply('NOPERM Aggregate invalidation denied')
        end
        redis.call('SET', KEYS[4], unavailable)
    end
    return 5
end

local conflict_field
if record_aware then
    conflict_field = 'conflict:' .. partition .. ':' .. record_offset
    if role == 'active' then
        local boundary = redis.call('HGET', KEYS[6], partition)
        local applied = redis.call('HGET', KEYS[6], 'applied:' .. partition)
        for _, value in pairs({boundary = boundary, applied = applied}) do
            if value and (#value ~= 19 or not string.match(value, '^%d+$')) then
                return redis.error_reply('Invalid aggregate offset state')
            end
        end
        if (boundary and record_offset < boundary) or (applied and record_offset <= applied) then
            if redis.call('HEXISTS', KEYS[6], conflict_field) == 1 then return 3 end
            return 2
        end
    end

    -- Stable routing and nondecreasing admission times are required for deterministic replay.
    -- Covered and stale live offsets above return their saved outcome before checking this rule.
    local route = redis.call('GET', KEYS[7])
    if route then
        local previous_partition, latest_admission = string.match(route, '^(%d+)|(%d+)$')
        if not previous_partition or not latest_admission then
            return redis.error_reply('Invalid aggregate routing marker')
        end
        if previous_partition ~= partition or tonumber(admission_ms) < tonumber(latest_admission) then
            return incompatible()
        end
    end
    writes[#writes + 1] = {'SET', KEYS[7], partition .. '|' .. admission_ms, 'EX', 604800}
end

-- Advance the applied offset in the same script as its projection and retain conflict outcomes.
-- Kafka delivers records for each assigned partition in offset order; the high watermark also
-- fences delayed invocations from an earlier assignment.
local function finish(result)
    if record_aware then
        if result == 3 then
            writes[#writes + 1] = {'HSET', KEYS[6], conflict_field, '1'}
        end
        if role == 'active' then
            writes[#writes + 1] = {'HSET', KEYS[6], 'applied:' .. partition, record_offset}
        end
    end
    local applied = apply_writes()
    if applied ~= 1 then return applied end
    return result
end

if skip == 'true' then return finish(0) end

local function valid_expiry(value)
    -- Redis expects integer milliseconds and Lua must be able to compare them exactly.
    return value and string.match(value, '^[1-9]%d*$') and tonumber(value) <= 9007199254740991
end

if not valid_expiry(bucket_expires_at) or not valid_expiry(marker_expires_at)
        or tonumber(marker_expires_at) <= tonumber(bucket_expires_at) then
    return redis.error_reply('ERR Invalid aggregate expiry')
end

local now = redis.call('TIME')
local now_millis = now[1] * 1000 + math.floor(now[2] / 1000)
local bucket_live = tonumber(bucket_expires_at) > now_millis
local marker_live = tonumber(marker_expires_at) > now_millis
if not record_aware and not bucket_live then return 0 end

-- A retained history marker carries the logical expiry for deterministic admission
-- even when an older event's serving bucket or physical marker has expired.
local stored_fingerprint = redis.call('GET', KEYS[3])
if record_aware then
    local history = redis.call('GET', KEYS[5])
    if history then
        local expiry, previous_partition, previous_fingerprint = string.match(history, '^(%d+)|(%d+)|(.+)$')
        if not expiry then
            return redis.error_reply('Invalid aggregate history marker')
        end
        if previous_partition ~= partition then
            return incompatible()
        end
        if tonumber(admission_ms) < tonumber(expiry) then
            if previous_fingerprint == fingerprint then return finish(2) end
            return finish(3)
        end
    elseif stored_fingerprint then
        if stored_fingerprint == fingerprint then return finish(2) end
        return finish(3)
    end
    writes[#writes + 1] = {'SET', KEYS[5], marker_expires_at .. '|' .. partition .. '|' .. fingerprint,
        'EX', 604800}
elseif stored_fingerprint then
    if stored_fingerprint == fingerprint then return 2 end
    return 3
end

if marker_live then
    writes[#writes + 1] = {'SET', KEYS[3], fingerprint, 'PXAT', marker_expires_at}
end
if not bucket_live then return finish(1) end

-- Redis Lua numbers cannot represent arbitrary monetary totals. Add decimal digits with carry.
local function add(left, right)
    local digits = {}
    local carry = 0
    for i = 0, math.max(#left, #right) - 1 do
        local left_digit = i < #left and string.byte(left, #left - i) - 48 or 0
        local right_digit = i < #right and string.byte(right, #right - i) - 48 or 0
        local sum = left_digit + right_digit + carry
        digits[#digits + 1] = string.char(48 + sum % 10)
        carry = math.floor(sum / 10)
    end
    if carry > 0 then
        digits[#digits + 1] = '1'
    end
    return string.reverse(table.concat(digits))
end

local function accumulate(previous)
    if not previous then
        return amount .. '|' .. ingested_at
    end
    local separator = string.find(previous, '|', 1, true)
    local latest = string.sub(previous, separator + 1)
    if ingested_at > latest then
        latest = ingested_at
    end
    return add(string.sub(previous, 1, separator - 1), amount) .. '|' .. latest
end

-- Up to one new field for each offset digit. Shared prefixes reuse fields within a currency.
local fields = {}
for length = 1, #offset do
    fields[length] = currency .. ':' .. string.sub(offset, 1, length)
end

-- GET, HGET and HMGET check the marker and hash types before any write.
local total = accumulate(redis.call('HGET', KEYS[1], currency))
local previous = redis.call('HMGET', KEYS[2], unpack(fields))
local updates = {}
for i, field in ipairs(fields) do
    updates[#updates + 1] = field
    updates[#updates + 1] = accumulate(previous[i])
end

-- Redis scripts do not roll back runtime errors. Check each exact write before mutating anything.
table.insert(writes, 1, {'HSET', KEYS[1], currency, total})
table.insert(writes, 2, {'HSET', KEYS[2], unpack(updates)})
table.insert(writes, 3, {'PEXPIREAT', KEYS[1], bucket_expires_at})
table.insert(writes, 4, {'PEXPIREAT', KEYS[2], bucket_expires_at})
return finish(1)
