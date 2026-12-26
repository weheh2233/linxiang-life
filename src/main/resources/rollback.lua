-- 下单彻底失败（重投次数超限）时，把预扣的库存和下单资格还回去
--
-- KEYS[1] = seckill:stock:{voucherId}   库存
-- KEYS[2] = seckill:order:{voucherId}   已下单用户集合
-- KEYS[3] = seckill:pending             待投递意图 outbox
-- ARGV[1] = userId
-- ARGV[2] = pending member（orderId:voucherId:userId）
--
-- 返回值：1 表示确实回补了；0 表示无需回补（幂等，防止重复回补导致库存虚增）

-- 先删意图，再判断是否需要回补。
-- 「已回补过」说明这条意图早已作废，留着会被 relay 无限重投
redis.call('ZREM', KEYS[3], ARGV[2])

if redis.call('SREM', KEYS[2], ARGV[1]) == 0 then
    return 0
end

redis.call('INCRBY', KEYS[1], 1)
return 1