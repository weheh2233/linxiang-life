package com.hmdp.task;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.utils.RedisConstants;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import javax.annotation.Resource;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.List;

/**
 * 秒杀库存预热。
 *
 * <p>为什么用 {@link ApplicationRunner} 而不是 {@code @PostConstruct}：
 * 预热属于"尽力而为"的动作，失败不应该阻止应用启动。</p>
 *
 * <p>预热内容（每张未结束的券）：
 * <ol>
 *     <li>{@code seckill:order:{id}} —— 已下单用户集合，从订单表重建（SADD 幂等）</li>
 *     <li>{@code seckill:begin:{id}} / {@code seckill:end:{id}} —— 时间窗口，供 Lua 校验</li>
 *     <li>{@code seckill:stock:{id}} —— 库存，用 SETNX，避免重启把已售出的库存重置</li>
 * </ol>
 *
 * <p>写入顺序固定为「集合 → 时间 → 库存」：库存一旦出现，其余数据必须已经就绪。</p>
 */
@Slf4j
@Component
public class SeckillStockWarmUp implements ApplicationRunner {

    @Resource
    private ISeckillVoucherService seckillVoucherService;
    @Resource
    private VoucherOrderMapper voucherOrderMapper;
    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Override
    public void run(ApplicationArguments args) {
        List<SeckillVoucher> activeVouchers;
        try {
            activeVouchers = seckillVoucherService.list(
                    new LambdaQueryWrapper<SeckillVoucher>()
                            .gt(SeckillVoucher::getEndTime, LocalDateTime.now()));
        } catch (Exception e) {
            log.error("秒杀库存预热：查询券列表失败，跳过预热", e);
            return;
        }

        if (activeVouchers.isEmpty()) {
            log.info("秒杀库存预热：没有进行中的活动，跳过");
            return;
        }

        log.info("秒杀库存预热开始，待处理 {} 张券", activeVouchers.size());

        int success = 0;
        for (SeckillVoucher voucher : activeVouchers) {
            try {
                if (warmUpOne(voucher)) {
                    success++;
                }
            } catch (Exception e) {
                // 单张券失败不影响其余券
                log.error("券 {} 预热失败，跳过", voucher.getVoucherId(), e);
            }
        }

        log.info("秒杀库存预热结束，成功 {} / {}", success, activeVouchers.size());
    }

    /**
     * 预热单张券。
     *
     * @return 是否预热成功
     */
    private boolean warmUpOne(SeckillVoucher voucher) {
        Long voucherId = voucher.getVoucherId();
        Integer stock = voucher.getStock();
        LocalDateTime beginTime = voucher.getBeginTime();
        LocalDateTime endTime = voucher.getEndTime();

        // 1. 先校验数据完整性，缺任何一项都不写，避免留下半截状态
        if (stock == null || beginTime == null || endTime == null) {
            log.warn("券 {} 数据不完整(stock={}, begin={}, end={})，跳过预热",
                    voucherId, stock, beginTime, endTime);
            return false;
        }

        // 2. 先补已下单用户集合：SADD 幂等，且必须在库存出现之前完成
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

        // 3. 写时间窗口：值是固定的，直接覆盖即可；缺了会被 Lua 判成"未开始"
        stringRedisTemplate.opsForValue().set(
                RedisConstants.SECKILL_BEGIN_KEY + voucherId,
                String.valueOf(toEpochMilli(beginTime)));
        stringRedisTemplate.opsForValue().set(
                RedisConstants.SECKILL_END_KEY + voucherId,
                String.valueOf(toEpochMilli(endTime)));

        // 4. 最后写库存：NX，已存在则不动，避免重启把已售出的库存重置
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
