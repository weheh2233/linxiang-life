package com.hmdp.task;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.service.ISeckillVoucherService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 应用启动时预热秒杀缓存。
 *
 * <p>为什么用 {@link ApplicationRunner} 而不是 {@code @PostConstruct}：
 * 预热属于"尽力而为"的动作，失败不应该阻止应用启动。</p>
 *
 * <p>本类只负责"什么时候预热、预热哪些券"，具体写哪些 key 由
 * {@link SeckillCacheWarmer} 负责，与新建券时的预热共用同一套逻辑。</p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SeckillStockWarmUp implements ApplicationRunner {

    private final ISeckillVoucherService seckillVoucherService;
    private final SeckillCacheWarmer seckillCacheWarmer;

    @Override
    public void run(ApplicationArguments args) {
        List<SeckillVoucher> activeVouchers;
        try {
            // 只预热未结束的券；未开始的券也会进 Redis，由 Lua 校验时间窗口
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
                if (seckillCacheWarmer.warmUp(voucher)) {
                    success++;
                }
            } catch (Exception e) {
                // 单张券失败不影响其余券
                log.error("券 {} 预热失败，跳过", voucher.getVoucherId(), e);
            }
        }

        log.info("秒杀库存预热结束，成功 {} / {}", success, activeVouchers.size());
    }
}
