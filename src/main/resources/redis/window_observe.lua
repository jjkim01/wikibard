local now = ARGV[1]
local from = ARGV[2]
local member = ARGV[3]
local user = ARGV[4]
local wiki = ARGV[5]
local isBot = ARGV[6]
local ttl = ARGV[7]

redis.call('ZADD', KEYS[1], now, member)
redis.call('PEXPIRE', KEYS[1], ttl)
if isBot == '1' then
  redis.call('ZADD', KEYS[2], now, member)
  redis.call('PEXPIRE', KEYS[2], ttl)
end
redis.call('ZADD', KEYS[3], now, user)
redis.call('PEXPIRE', KEYS[3], ttl)
redis.call('ZADD', KEYS[4], now, wiki)
redis.call('PEXPIRE', KEYS[4], ttl)

local function sweep(key)
  redis.call('ZREMRANGEBYSCORE', key, '-inf', '(' .. from)
  return redis.call('ZCOUNT', key, from, now)
end

return {sweep(KEYS[1]), sweep(KEYS[3]), sweep(KEYS[2]), sweep(KEYS[4])}
