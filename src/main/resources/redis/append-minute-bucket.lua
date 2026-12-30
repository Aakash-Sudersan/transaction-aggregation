local currency, amount, ingested_at, offset, expires_at, fingerprint = unpack(ARGV)

local now = redis.call('TIME')
local now_millis = now[1] * 1000 + math.floor(now[2] / 1000)
if tonumber(expires_at) <= now_millis then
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

-- Read and compute both updates before mutating either hash.
local total = accumulate(redis.call('HGET', KEYS[1], currency))
local previous = redis.call('HMGET', KEYS[2], unpack(fields))
local updates = {}
for i, field in ipairs(fields) do
    updates[#updates + 1] = field
    updates[#updates + 1] = accumulate(previous[i])
end

-- All reads and computations precede the first write. Redis scripts do not roll back runtime errors.
redis.call('HSET', KEYS[1], currency, total)
redis.call('HSET', KEYS[2], unpack(updates))
-- Fixed bucket expiry. The reader must retry if its read spans a UTC minute turnover.
redis.call('PEXPIREAT', KEYS[1], expires_at)
redis.call('PEXPIREAT', KEYS[2], expires_at)
redis.call('SET', KEYS[3], fingerprint, 'PXAT', expires_at)
return 1
