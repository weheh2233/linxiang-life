package com.hmdp.mq;

import com.hmdp.config.RabbitConfig;
import com.hmdp.event.SeckillMessage;
import com.hmdp.service.IVoucherOrderService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

/**
 * 秒杀订单死信消费者。
 *
 * <p>消息进入死信队列，说明它已经被重试到上限仍然失败，
 * 订单不会再被创建，Redis 中的预扣必须还回去，否则库存会永久少卖。</p>
 *
 * <p>注意：本方法必须吞掉所有异常。如果在这里抛出异常，
 * 死信消息会再次被重投，形成新的循环。</p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SeckillDeadLetterConsumer {

    private final IVoucherOrderService voucherOrderService;

    @RabbitListener(queues = RabbitConfig.SECKILL_DLX_QUEUE)
    public void onDeadLetter(SeckillMessage message) {
        log.error("秒杀订单进入死信队列，开始回补: orderId={}, voucherId={}, userId={}",
                message.getOrderId(), message.getVoucherId(), message.getUserId());

        try {
            voucherOrderService.abandonPending(
                    message.getOrderId(), message.getVoucherId(), message.getUserId());
        } catch (Exception e) {
            // 回补失败只能人工介入，但不能让异常逃出去，否则死信消息会被反复重投
            log.error("死信回补失败，需要人工处理: orderId={}, voucherId={}, userId={}",
                    message.getOrderId(), message.getVoucherId(), message.getUserId(), e);
        }
    }
}
