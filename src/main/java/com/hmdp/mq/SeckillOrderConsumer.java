package com.hmdp.mq;


import com.hmdp.config.RabbitConfig;
import com.hmdp.event.SeckillMessage;
import com.hmdp.service.IVoucherOrderService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.LinkedBlockingDeque;

/**
 * 秒杀订单消费者：先收进本地缓冲，再由定时任务成批落库。
 *
 * <p>为什么要攒批：每单一次事务，就要付一次「两次 fsync + 一次行锁」的钱。
 * 攒 50 条一起提交，这 50 条只付一次。</p>
 *
 * <p><b>为什么丢掉消息也不怕</b>：listener 把消息塞进缓冲就返回，框架立刻 ack。
 * 如果进程在这之前崩了、或者缓冲满了被丢弃，这批消息确实没了——
 * 但 Redis 里的 outbox（{@code seckill:pending}）还留着对应意图，
 * 60 秒后 relay 会把它们重新投递回来。所以这里的“丢”是可恢复的。</p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SeckillOrderConsumer {

    /** 一次最多提交多少条 */
    private static final int BATCH_SIZE = 50;

    /** 缓冲上限，超过就丢弃（靠 outbox + relay 重投兜底），防止 OOM */
    private static final int BUFFER_LIMIT = 10_000;

    private final IVoucherOrderService voucherOrderService;

    private final Queue<SeckillMessage> buffer = new LinkedBlockingDeque<>(BUFFER_LIMIT);

    @RabbitListener(queues = RabbitConfig.SECKILL_ORDER_QUEUE)
    public void onSeckillMessage(SeckillMessage message) {
        if(!buffer.offer(message)) {
            log.warn("本地缓冲已满，丢弃一条等 relay 重投: orderId={}", message.getOrderId());
        }
    }

    /**
     * 每 10ms 取一批落库。单线程执行，天然串行，不需要额外加锁。
     */
    @Scheduled(fixedDelay = 10)
    public void flush() {
        if (buffer.isEmpty()) {
            return;
        }
        List<SeckillMessage> batch = new ArrayList<>(BATCH_SIZE);
        while (batch.size() < BATCH_SIZE) {
            SeckillMessage message = buffer.poll();
            if (message == null) {
                break;
            }
            batch.add(message);
        }
        if (batch.isEmpty()) {
            return;
        }
        try {
            voucherOrderService.createOrdersFromMessages(batch);
        } catch (Exception e) {
            // 这一批没落库，消息已被 ack；但 outbox 里的意图还在，relay 会重投
            log.error("批量落库失败，等待 relay 重投: size={}", batch.size(), e);
        }
    }
}
