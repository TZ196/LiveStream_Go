-- 次数、场次和房间都参与指纹。登记发生在发布前，不能据此给客户端发接受确认。
local identity, reserved, processed = unpack(KEYS)
local expected, fingerprint, timestamp, expires, saved = unpack(ARGV)
check_instance(ARGV[6])
local marker = redis.call('GET', identity)
if not marker or string.sub(marker, 1, #expected) ~= expected then return redis.error_reply('LEDGER_CHANGED') end
local cutoff = tonumber(string.sub(marker, #expected+1))
if not cutoff then return redis.error_reply('INVALID_LEDGER') end
local prior = redis.call('GET', reserved)
local counted = redis.call('GET', processed)
-- 首次登记也查一次已有 SQL 明细，兼容比当前账本更早的请求。
if not prior and not counted and saved == 'unread' then return 'lookup' end
local from_sql = saved ~= 'unread' and saved ~= '' and saved
local original = prior or counted or from_sql
if (prior and counted and prior ~= counted) or (from_sql and original ~= from_sql) then
  return redis.error_reply('LIKE_IDENTITY_MISMATCH')
end
if original and original ~= fingerprint then return 'conflict' end
if not original and tonumber(timestamp) <= cutoff then return 'unknown' end
if not prior then redis.call('SET', reserved, fingerprint, 'PXAT', expires) end
return 'ok'
