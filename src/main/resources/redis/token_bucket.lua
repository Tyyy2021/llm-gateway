-- KEYS[1] = bucket key
-- ARGV[1] = refill rate per second
-- ARGV[2] = burst capacity
-- ARGV[3] = permits requested
local nowParts = redis.call('TIME')
local nowMicros = nowParts[1] * 1000000 + nowParts[2]

local rate = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local permits = tonumber(ARGV[3])

if rate == nil or burst == nil or permits == nil or rate <= 0 or burst <= 0 or permits <= 0 then
  return {0, -1, 0}
end

if permits > burst then
  return {0, -1, burst}
end

local bucket = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(bucket[1])
local lastRefillMicros = tonumber(bucket[2])

if tokens == nil then
  tokens = burst
end
if lastRefillMicros == nil then
  lastRefillMicros = nowMicros
end

local elapsedSeconds = math.max(0, nowMicros - lastRefillMicros) / 1000000
tokens = math.min(burst, tokens + elapsedSeconds * rate)

if tokens >= permits then
  tokens = tokens - permits
  redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', nowMicros)
  redis.call('PEXPIRE', KEYS[1], math.ceil((burst / rate) * 2000))
  return {1, 0, math.floor(tokens)}
end

local retryAfterMillis = math.ceil(((permits - tokens) / rate) * 1000)
redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', nowMicros)
redis.call('PEXPIRE', KEYS[1], math.ceil((burst / rate) * 2000))
return {0, retryAfterMillis, math.floor(tokens)}
