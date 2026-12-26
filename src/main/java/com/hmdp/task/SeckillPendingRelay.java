package com.hmdp.task;

import com.hmdp.config.RabbitConfig;
import com.hmdp.event.SeckillMessage;
import com.hmdp.mq.SeckillCorrelationData;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.utils.RedisConstants;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import org.springframework.data.redis.core.ZSetOperations;

import java.util.Set;

/**
 * 秒杀发送意图的中继任务（Redis outbox 的 relay 端）。
 *
 * <p>Lua 预扣成功时会往 {@code seckill:pending} 写一条意图，消费者建单成功后销账。
 * 如果进程在「预扣成功」和「消息投出去」之间挂了，这条意图会一直留在 ZSET 里，
 * 本任务负责把它重新投递出去。</p>
 *
 * <p>职责边界：<b>只重投 + 计数，不销账</b>。销账永远由消费端完成，
 * 唯一例外是重投次数耗尽时的 {@code abandonPending}。</p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SeckillPendingRelay implements ApplicationRunner {

    /**
     * 消息在 pending 里停留超过这个时间，才认为「大概率没投出去」。
     *
     * <p>不能设太短：压测时消息在队列里排队就可能超过 10s，
     * 那会把「还在排队」误判成「丢了」，重投出重复消息。</p>
     */
    private static final long REDELIVER_AFTER_MS = 60_000L;

    /**
     * 真正放弃并回补之前再等这么久。
     *
     * <p>必须远大于重投阈值：放弃意味着「退库存」，一旦消息其实还在路上，
     * 这一退就会让 Redis 库存虚高，后续请求被错误放行。</p>
     */
    private static final long ABANDON_AFTER_MS = 300_000L;

    /** 每轮最多处理多少条，避免一次扫太多拖长持锁时间 */
    private static final int BATCH_SIZE = 100;

    /** 重投次数上限 */
    private static final int MAX_RETRY = 5;

    private final StringRedisTemplate stringRedisTemplate;
    private final RabbitTemplate rabbitTemplate;
    private final RedissonClient redissonClient;
    private final IVoucherOrderService voucherOrderService;

    /** 启动即扫一轮：重启后的自愈靠这一下，不能等定时器 */
    @Override
    public void run(ApplicationArguments args) {
        relay();
    }

    @Scheduled(fixedDelayString = "${hmdp.seckill.relay-interval-ms:2000}")
    public void relay() {
        RLock lock = redissonClient.getLock(RedisConstants.SECKILL_RELAY_LOCK);
        boolean locked = false;
        try {
            locked = lock.tryLock();
            if (!locked) {
                // 另一个实例正在跑，直接跳过
                return;
            }
            doRelay();
        } catch (Exception e) {
            log.error("秒杀 pending relay 执行异常", e);
        } finally {
            if (locked && lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    private void doRelay() {
        long deadline = System.currentTimeMillis() - REDELIVER_AFTER_MS;
        // 连 score 一起取回来：score 就是这条意图的创建时间，用来判断还能不能放弃
        Set<ZSetOperations.TypedTuple<String>> tuples = stringRedisTemplate.opsForZSet()
                .rangeByScoreWithScores(RedisConstants.SECKILL_PENDING_KEY,
                        Double.NEGATIVE_INFINITY, deadline, 0, BATCH_SIZE);

        if (tuples == null || tuples.isEmpty()) {
            return;
        }

        for (ZSetOperations.TypedTuple<String> tuple : tuples) {
            String member = tuple.getValue();
            if (member == null) {
                continue;
            }
            long createdAt = tuple.getScore() == null ? 0L : tuple.getScore().longValue();
            try {
                republish(member, createdAt);
            } catch (Exception e) {
                // 单条失败不影响其余条，下一轮还会扫到它
                log.error("pending 重投失败: member={}", member, e);
            }
        }
    }

    private void republish(String member, long createdAt) {
        Long[] ids = parse(member);
        if (ids == null) {
            log.error("pending member 格式非法，直接移除: {}", member);
            stringRedisTemplate.opsForZSet().remove(RedisConstants.SECKILL_PENDING_KEY, member);
            return;
        }
        Long orderId = ids[0];
        Long voucherId = ids[1];
        Long userId = ids[2];

        Object retryObj = stringRedisTemplate.opsForHash()
                .get(RedisConstants.SECKILL_PENDING_RETRY_KEY, member);
        int retry = retryObj == null ? 0 : Integer.parseInt(retryObj.toString());

        long age = System.currentTimeMillis() - createdAt;

        if (retry >= MAX_RETRY) {
            // 只有真正超过放弃窗口才回补；否则按 30s 退避继续重投
            if (age >= ABANDON_AFTER_MS) {
                log.error("pending 超过放弃窗口，查库后收尾: orderId={}, voucherId={}, userId={}, age={}s",
                        orderId, voucherId, userId, age / 1000);
                voucherOrderService.abandonPending(orderId, voucherId, userId);
                return;
            }
            long nextAllowed = createdAt + REDELIVER_AFTER_MS
                    + (retry - MAX_RETRY + 1) * 30_000L;   // 超限后每 30s 一次
            if (System.currentTimeMillis() < nextAllowed) {
                return;
            }
        }

        stringRedisTemplate.opsForHash()
                .increment(RedisConstants.SECKILL_PENDING_RETRY_KEY, member, 1);

        rabbitTemplate.convertAndSend(
                RabbitConfig.SECKILL_EXCHANGE,
                RabbitConfig.SECKILL_BINDING_KEY,
                new SeckillMessage(orderId, voucherId, userId),
                new SeckillCorrelationData(orderId, voucherId, userId));

        log.warn("pending 重投: orderId={}, voucherId={}, userId={}, retry={}",
                orderId, voucherId, userId, retry);
    }

    private Long[] parse(String member) {
        String[] parts = member.split(":");
        if (parts.length != 3) {
            return null;
        }
        try {
            return new Long[]{
                    Long.valueOf(parts[0]), Long.valueOf(parts[1]), Long.valueOf(parts[2])};
        } catch (NumberFormatException e) {
            return null;
        }
    }
}