-- Worker 裁定已持久化。只推进本实时分区的下一条位置，不触碰计数、榜单和原指纹。
check_instance(ARGV[1])
if redis.call('GET',KEYS[2]) ~= ARGV[2] then return redis.error_reply('PROJECTION_IDENTITY_CHANGED') end
local old = redis.call('GET',KEYS[1])
local next_offset = ARGV[3]
if old and not string.match(old,'^%d+$') then return redis.error_reply('INVALID_OFFSET') end
if not old or #next_offset > #old or (#next_offset == #old and next_offset > old) then
  redis.call('SET',KEYS[1],next_offset)
end
return 1
