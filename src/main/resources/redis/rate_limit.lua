-- 키의 요청 수를 하나 올리고, 처음 센 요청이면 창 길이만큼 만료를 건다(고정 창)
local count = redis.call('INCR', KEYS[1])
if count == 1 then
  redis.call('PEXPIRE', KEYS[1], ARGV[1])
end
return count
