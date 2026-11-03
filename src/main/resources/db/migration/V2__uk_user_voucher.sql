-- =============================================================
-- D3：为优惠券订单表补充「一人一单」唯一约束
--
-- 背景：原实现的幂等依赖 Redis 的 SADD 标记 + Redisson 分布式锁。
--       一旦 Redis 数据丢失或锁过期，仍然可能写入重复订单。
--       因此在数据库层增加唯一索引，作为幂等的最后一道防线。
--
-- 执行前请先确认没有历史重复数据，否则 ALTER 会失败：
--   SELECT user_id, voucher_id, COUNT(*) AS cnt
--     FROM tb_voucher_order
--    GROUP BY user_id, voucher_id
--   HAVING cnt > 1;
--
-- 若存在重复数据，可按 id 仅保留最早的一条后再执行本脚本：
--   DELETE o1 FROM tb_voucher_order o1
--     JOIN tb_voucher_order o2
--       ON o1.user_id = o2.user_id
--      AND o1.voucher_id = o2.voucher_id
--      AND o1.id > o2.id;
-- =============================================================

ALTER TABLE `tb_voucher_order`
    ADD UNIQUE INDEX `uk_user_voucher` (`user_id`, `voucher_id`) USING BTREE;
