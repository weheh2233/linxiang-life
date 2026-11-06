package com.hmdp.task;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.utils.RedisConstants;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.List;

/**
 * 秒杀缓存的写入组件。
 *
 * <p>被两处复用，保证写入 Redis 的内容始终一致：</p>
 * <ul>
 *     <li>{@link SeckillStockWarmUp}：应用启动时批量预热</li>
 *     <li>{@code VoucherServiceImpl#addSeckillVoucher}：新建秒杀券时立即预热</li>
 * </ul>
 *
 * <p>写入顺序固定为「已下单集合 → 时间窗口 → 库存」，
 * 库存一旦出现，其余数据必须已经就绪。</p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SeckillCacheWarmer {

    private final VoucherOrderMapper voucherOrderMapper;
    private final StringRedisTemplate stringRedisTemplate;

    /**
     * 把一张秒杀券写入 Redis。
     *
     * @return 是否写入成功（数据不完整时返回 false）
     */
    public boolean warmUp(SeckillVoucher voucher) {
        Long voucherId = voucher.getVoucherId();
        Integer stock = voucher.getStock();
        LocalDateTime beginTime = voucher.getBeginTime();
        LocalDateTime endTime = voucher.getEndTime();

        // 1. 先校验数据完整性，缺任何一项都不写，避免留下半截状态
        if (voucherId == null || stock == null || beginTime == null || endTime == null) {
            log.warn("券 {} 数据不完整(stock={}, begin={}, end={})，跳过预热",
                    voucherId, stock, beginTime, endTime);
            return false;
        }

        // 2. 已下单用户集合：从订单表重建，SADD 幂等，必须在库存出现之前完成
        List<VoucherOrder> orders = voucherOrderMapper.selectList(
                new LambdaQueryWrapper<VoucherOrder>()
                        .select(VoucherOrder::getUserId)
                        .eq(VoucherOrder::getVoucherId, voucherId));

        String[] userIds = orders.stream()
                .map(o -> String.valueOf(o.getUserId()))
                .toArray(String[]::new);

        if (userIds.length > 0) {
            stringRedisTemplate.opsForSet()
                    .add(RedisConstants.SECKILL_ORDER_KEY + voucherId, userIds);
        }

        // 3. 时间窗口：值固定，直接覆盖；缺了会被 Lua 判成"未开始"
        stringRedisTemplate.opsForValue().set(
                RedisConstants.SECKILL_BEGIN_KEY + voucherId,
                String.valueOf(toEpochMilli(beginTime)));
        stringRedisTemplate.opsForValue().set(
                RedisConstants.SECKILL_END_KEY + voucherId,
                String.valueOf(toEpochMilli(endTime)));

        // 4. 库存：NX，已存在则不动，避免重启把已售出的库存重置
        Boolean written = stringRedisTemplate.opsForValue()
                .setIfAbsent(RedisConstants.SECKILL_STOCK_KEY + voucherId, String.valueOf(stock));

        log.info("预热完成: voucherId={}, 已下单用户={}, 库存={}, 是否新建={}, 开始={}, 结束={}",
                voucherId, userIds.length, stock, Boolean.TRUE.equals(written), beginTime, endTime);
        return true;
    }

    private long toEpochMilli(LocalDateTime time) {
        return time.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
    }
}
