local untilAt = tonumber(ARGV[1]) + tonumber(ARGV[2])
if redis.call('SET', KEYS[1], untilAt, 'NX', 'PX', ARGV[2]) then
  return 1
end
local current = tonumber(redis.call('GET', KEYS[1]))
if current == nil or current <= tonumber(ARGV[1]) then
  redis.call('SET', KEYS[1], untilAt, 'PX', ARGV[2])
  return 1
end
return 0
