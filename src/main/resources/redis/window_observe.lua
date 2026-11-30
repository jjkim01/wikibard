local now = ARGV[1]
local from = ARGV[2]
local member = ARGV[3]
local user = ARGV[4]
local isBot = ARGV[5]
local ttl = ARGV[6]

redis.call('ZADD', KEYS[1], now, member)
redis.call('PEXPIRE', KEYS[1], ttl)
if isBot == '1' then
  redis.call('ZADD', KEYS[2], now, member)
  redis.call('PEXPIRE', KEYS[2], ttl)
end
-- 편집자 집합에는 사람 계정만 넣는다. 봇 계정은 편집자로 세지 않는다
if isBot ~= '1' then
  redis.call('ZADD', KEYS[3], now, user)
  redis.call('PEXPIRE', KEYS[3], ttl)
end

local function sweep(key)
  redis.call('ZREMRANGEBYSCORE', key, '-inf', '(' .. from)
  return redis.call('ZCOUNT', key, from, now)
end

return {sweep(KEYS[1]), sweep(KEYS[3]), sweep(KEYS[2])}
