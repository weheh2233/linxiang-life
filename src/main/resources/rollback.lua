-- 下单彻底失败（重投次数超限）时，把预扣的库存和下单资格还回去
--
-- KEYS[1] = seckill:stock:{voucherId}   库存
-- KEYS[2] = seckill:order:{voucherId}   已下单用户集合
-- ARGV[1] = userId
--
-- 返回值：1 表示确实回补了；0 表示无需回补（幂等，防止重复回补导致库存虚增）

-- 用 SREM 的返回值判断：如果这个用户根本不在集合里，
-- 说明这笔预扣已经被回补过（或者从未发生过），直接返回 0
if redis.call('SREM', KEYS[2], ARGV[1]) == 0 then
    return 0
end

redis.call('INCRBY', KEYS[1], 1)
return 1
