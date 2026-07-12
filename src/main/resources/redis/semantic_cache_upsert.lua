local entryKey = KEYS[1]
local capacityKey = KEYS[2]

local namespaceHash = ARGV[1]
local promptHash = ARGV[2]
local rendererVersion = ARGV[3]
local embeddingSpace = ARGV[4]
local vector = ARGV[5]
local response = ARGV[6]
local createdAt = tonumber(ARGV[7])
local ttlMillis = tonumber(ARGV[8])
local maxEntries = tonumber(ARGV[9])

if createdAt == nil or ttlMillis == nil or maxEntries == nil
        or ttlMillis <= 0 or maxEntries <= 0 then
    return redis.error_reply('invalid semantic cache write arguments')
end

redis.call('HSET', entryKey,
        'namespace_hash', namespaceHash,
        'prompt_hash', promptHash,
        'renderer_version', rendererVersion,
        'embedding_space', embeddingSpace,
        'vector', vector,
        'response', response,
        'created_at', createdAt)
redis.call('PEXPIRE', entryKey, ttlMillis)
redis.call('ZADD', capacityKey, createdAt, entryKey)

local evicted = 0
local cutoff = createdAt - ttlMillis
local stale = redis.call('ZRANGEBYSCORE', capacityKey, '-inf', cutoff)
for _, staleKey in ipairs(stale) do
    redis.call('DEL', staleKey)
    evicted = evicted + 1
end
redis.call('ZREMRANGEBYSCORE', capacityKey, '-inf', cutoff)

local overflow = redis.call('ZCARD', capacityKey) - maxEntries
if overflow > 0 then
    local oldest = redis.call('ZRANGE', capacityKey, 0, overflow - 1)
    for _, oldestKey in ipairs(oldest) do
        redis.call('DEL', oldestKey)
        redis.call('ZREM', capacityKey, oldestKey)
        evicted = evicted + 1
    end
end

redis.call('PEXPIRE', capacityKey, ttlMillis * 2)
return evicted
