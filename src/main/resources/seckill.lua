-- 1.参数列表
-- 1.1.优惠券id
local voucherId = ARGV[1]
-- 1.2.用户id
local userId = ARGV[2]
-- 1.3 订单id
local orderId = ARGV[3]

-- 2.数据key
-- 2.1.库存key
local stockKey = 'seckill:stock:' .. voucherId
-- 2.2.订单key
local orderKey = 'seckill:order:' .. voucherId

-- 3.脚本业务
-- 3.0 时间窗口校验
local now = tonumber(ARGV[4])

local beginAt = tonumber(redis.call('get', 'seckill:begin:' .. voucherId))
if beginAt == nil or now < beginAt then
    return 4          -- 未开始
end

local endAt = tonumber(redis.call('get', 'seckill:end:' .. voucherId))
if endAt ~= nil and now > endAt then
    return 5          -- 已结束
end
-- 3.1.判断用户是否下单 SISMEMBER orderKey userId
if(redis.call('sismember', orderKey, userId) == 1) then
    -- 3.3.存在，说明是重复下单，返回2
    return 2
end
-- 3.2.判断库存是否充足 get stockKey
local stock = tonumber(redis.call('get', stockKey))
if stock == nil then
    return 3          -- 未预热
end
if stock <= 0 then
    return 1          -- 库存不足
end

-- 3.4.扣库存 incrby stockKey -1
redis.call('incrby', stockKey, -1)
-- 3.5.下单（保存用户）sadd orderKey userId
redis.call('sadd', orderKey, userId)
-- 3.6.在扣减成功后，把这条“发送意图”写进 ZSET
-- member = orderId:voucherId:userId，score = 毫秒时间戳
local pendingMember = orderId .. ':' .. voucherId .. ':' .. userId
redis.call('zadd', 'seckill:pending', now, pendingMember)

return 0