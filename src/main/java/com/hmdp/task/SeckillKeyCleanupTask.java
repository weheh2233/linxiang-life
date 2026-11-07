package com.hmdp.task;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.utils.RedisConstants;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;

/**
 * 已结束秒杀活动的缓存清理。
 *
 * <p>秒杀的四个 key（库存 / 已下单集合 / 开始时间 / 结束时间）都是<b>永不过期</b>的：
 * 库存和集合必须长期准确，时间窗口也要供 Lua 校验。
 * 但活动结束后它们就没有价值了，不清理会一直占内存。</p>
 *
 * <p>保留 {@code retentionHours} 小时的宽限期再删，避免活动刚结束、
 * 还有消息在队列里重试或人工补单时把数据删掉。</p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SeckillKeyCleanupTask {

    private static final int BATCH_SIZE = 200;

    private final ISeckillVoucherService seckillVoucherService;
    private final StringRedisTemplate stringRedisTemplate;

    /** 活动结束后保留多少小时再清理 */
    @Value("${hmdp.seckill.cleanup-retention-hours:24}")
    private long retentionHours;

    @Scheduled(cron = "${hmdp.seckill.cleanup-cron:0 30 3 * * ?}")
    public void cleanup() {
        LocalDateTime deadline = LocalDateTime.now().minusHours(retentionHours);

        List<SeckillVoucher> expiredVouchers;
        try {
            expiredVouchers = seckillVoucherService.list(
                    new LambdaQueryWrapper<SeckillVoucher>()
                            .lt(SeckillVoucher::getEndTime, deadline)
                            .orderByAsc(SeckillVoucher::getEndTime)
                            .last("LIMIT " + BATCH_SIZE));
        } catch (Exception e) {
            log.error("秒杀缓存清理：查询已结束活动失败", e);
            return;
        }

        if (expiredVouchers.isEmpty()) {
            return;
        }

        int totalDeleted = 0;
        for (SeckillVoucher voucher : expiredVouchers) {
            Long voucherId = voucher.getVoucherId();
            List<String> keys = new ArrayList<>(4);
            keys.add(RedisConstants.SECKILL_STOCK_KEY + voucherId);
            keys.add(RedisConstants.SECKILL_ORDER_KEY + voucherId);
            keys.add(RedisConstants.SECKILL_BEGIN_KEY + voucherId);
            keys.add(RedisConstants.SECKILL_END_KEY + voucherId);

            try {
                Long deleted = stringRedisTemplate.delete(keys);
                totalDeleted += deleted == null ? 0 : deleted.intValue();
                log.info("已清理秒杀缓存: voucherId={}, endTime={}, 删除 {} 个 key",
                        voucherId, voucher.getEndTime(), deleted);
            } catch (Exception e) {
                log.error("清理秒杀缓存失败: voucherId={}", voucherId, e);
            }
        }

        log.info("秒杀缓存清理完成: 处理 {} 个已结束活动, 共删除 {} 个 key",
                expiredVouchers.size(), totalDeleted);
    }
}
