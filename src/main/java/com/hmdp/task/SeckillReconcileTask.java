package com.hmdp.task;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.utils.RedisConstants;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 秒杀库存对账。
 *
 * <p>前面几条链路（发送失败回补、消费失败进死信回补）都是"事前预防"，
 * 但回补本身也可能失败（比如回补时 Redis 不可用），因此需要一个"事后核对"。</p>
 *
 * <p>核对两条不变式（对进行中的秒杀券）：</p>
 * <ol>
 *     <li>Redis 库存 == MySQL 库存</li>
 *     <li>Redis 已下单集合大小 == MySQL 订单数</li>
 * </ol>
 *
 * <p><b>为什么要连续两次不一致才告警</b>：异步链路本身存在在途消息，
 * 压测或高并发时两者短暂不等是正常的，一次就报警会产生大量误报。</p>
 *
 * <p>本任务只做检测与告警，<b>不自动修正</b>：自动修 Redis 库存可能掩盖真实缺陷，
 * 修正动作留给人工或专门的数据修复任务。</p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SeckillReconcileTask {

    private final ISeckillVoucherService seckillVoucherService;
    private final VoucherOrderMapper voucherOrderMapper;
    private final StringRedisTemplate stringRedisTemplate;

    /** 记录每个券连续不一致的次数，用于过滤在途消息造成的短暂偏差 */
    private final Map<Long, Integer> mismatchStreak = new ConcurrentHashMap<>();

    @Scheduled(
            initialDelayString = "${hmdp.seckill.reconcile-initial-delay-ms:60000}",
            fixedDelayString = "${hmdp.seckill.reconcile-interval-ms:300000}")
    public void reconcile() {
        List<SeckillVoucher> vouchers;
        try {
            vouchers = seckillVoucherService.list(
                    new LambdaQueryWrapper<SeckillVoucher>()
                            .gt(SeckillVoucher::getEndTime, LocalDateTime.now()));
        } catch (Exception e) {
            log.error("秒杀对账：查询券列表失败", e);
            return;
        }

        for (SeckillVoucher voucher : vouchers) {
            Long voucherId = voucher.getVoucherId();
            try {
                check(voucherId, voucher.getStock());
            } catch (Exception e) {
                log.error("秒杀对账异常: voucherId={}", voucherId, e);
            }
        }
    }

    private void check(Long voucherId, Integer dbStock) {
        String stockKey = RedisConstants.SECKILL_STOCK_KEY + voucherId;
        String orderKey = RedisConstants.SECKILL_ORDER_KEY + voucherId;

        String redisStockStr = stringRedisTemplate.opsForValue().get(stockKey);
        if (redisStockStr == null) {
            // 没有预热属于正常情况（未开始的券不会被预热），不参与对账
            return;
        }

        long redisStock = Long.parseLong(redisStockStr);
        long redisOrderCount = stringRedisTemplate.opsForSet().size(orderKey) == null
                ? 0L : stringRedisTemplate.opsForSet().size(orderKey);

        Integer counted = voucherOrderMapper.selectCount(
                new LambdaQueryWrapper<VoucherOrder>().eq(VoucherOrder::getVoucherId, voucherId));
        long dbOrderCount = counted == null ? 0L : counted;

        boolean stockMatch = dbStock != null && redisStock == dbStock;
        boolean orderMatch = redisOrderCount == dbOrderCount;

        if (stockMatch && orderMatch) {
            mismatchStreak.remove(voucherId);
            return;
        }

        int streak = mismatchStreak.merge(voucherId, 1, Integer::sum);
        String detail = String.format(
                "库存 redis=%d, db=%s；订单数 redis=%d, db=%s",
                redisStock, dbStock, redisOrderCount, dbOrderCount);

        if (streak >= 2) {
            // 连续两次不一致，说明不是在途消息，需要人工介入
            log.error("秒杀对账不一致（连续 {} 次）: voucherId={}, {}", streak, voucherId, detail);
        } else {
            log.warn("秒杀对账偏差（可能是在途消息）: voucherId={}, {}", voucherId, detail);
        }
    }
}
