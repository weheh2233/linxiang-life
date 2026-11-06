package com.hmdp.mq;


import com.hmdp.config.RabbitConfig;
import com.hmdp.event.SeckillMessage;
import com.hmdp.service.IVoucherOrderService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;
@Slf4j
@Component
@RequiredArgsConstructor
public class SeckillOrderConsumer {

    private final IVoucherOrderService voucherOrderService;

    @RabbitListener(queues = RabbitConfig.SECKILL_ORDER_QUEUE)
    public void onSeckillMessage(SeckillMessage message) {
        voucherOrderService.createOrderFromMessage(message);
    }
}