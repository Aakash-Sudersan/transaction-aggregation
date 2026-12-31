local currency, amount, ingested_at, offset, bucket_expires_at, marker_expires_at, fingerprint = unpack(ARGV)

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
if tonumber(bucket_expires_at) <= now_millis then
    return 0
end

local stored_fingerprint = redis.call('GET', KEYS[3])
if stored_fingerprint then
    if stored_fingerprint == fingerprint then
        return 2
    end
    return 3
end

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
local writes = {
    {'HSET', KEYS[1], currency, total},
    {'HSET', KEYS[2], unpack(updates)},
    {'PEXPIREAT', KEYS[1], bucket_expires_at},
    {'PEXPIREAT', KEYS[2], bucket_expires_at},
    {'SET', KEYS[3], fingerprint, 'PXAT', marker_expires_at},
}
for _, write in ipairs(writes) do
    if not redis.acl_check_cmd(unpack(write)) then
        return redis.error_reply('NOPERM Aggregate write denied for ' .. write[1])
    end
end
for _, write in ipairs(writes) do
    redis.call(unpack(write))
end
return 1
