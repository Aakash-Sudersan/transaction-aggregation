-- A writer updates both hashes atomically. Discover currencies and fetch their selected
-- offset prefixes in one script so a newly written currency cannot be missed between reads.
local results = {}
for _, currency in ipairs(redis.call('HKEYS', KEYS[1])) do
    local fields = {}
    for i, prefix in ipairs(ARGV) do
        fields[i] = currency .. ':' .. prefix
    end
    local values = redis.call('HMGET', KEYS[2], unpack(fields))
    for _, value in ipairs(values) do
        if value then
            results[#results + 1] = currency
            results[#results + 1] = value
        end
    end
end
return results
