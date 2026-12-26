-- Redis 库存与 DB 不一致时的纠偏：以 MySQL 为准重设 Redis 库存
--
-- 只有"DB 已经扣不出库存、Redis 却还有"才会走到这里，
-- 说明两边已经不同步（Redis 多算），此时回补只会让偏差更大，
-- 正确做法是把 Redis 拉回 DB 的真实值，让后续请求被 Lua 直接挡掉。
--
-- KEYS[1] = seckill:stock:{voucherId}   库存
-- KEYS[2] = seckill:order:{voucherId}   已下单用户集合
-- KEYS[3] = seckill:pending             待投递意图 outbox
-- KEYS[4] = seckill:pending:retry       重投计数
-- ARGV[1] = dbStock   以 DB 为准的库存
-- ARGV[2] = userId
-- ARGV[3] = pending member（orderId:voucherId:userId）

-- 1.以 DB 为准覆盖库存
redis.call('SET', KEYS[1], ARGV[1])
-- 2.把这次预扣占掉的名额放回去，否则该用户永远不能再下单
redis.call('SREM', KEYS[2], ARGV[2])
-- 3.删掉这次意图，避免 relay 无限重投
redis.call('ZREM', KEYS[3], ARGV[3])
redis.call('HDEL', KEYS[4], ARGV[3])

return 1
