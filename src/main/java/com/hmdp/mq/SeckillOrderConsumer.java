package com.hmdp.mq;


import com.hmdp.config.RabbitConfig;
import com.hmdp.event.SeckillMessage;
import com.hmdp.service.IVoucherOrderService;
import lombok.RequiredArgsConstructor;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class SeckillOrderConsumer {

    private final IVoucherOrderService voucherOrderService;

    @RabbitListener(queues = RabbitConfig.SECKILL_ORDER_QUEUE)
    public void onSeckillMessage(SeckillMessage message) {
        voucherOrderService.createOrderFromMessage(message);
    }
}