package com.hmdp.mq;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.hmdp.event.SeckillMessage;
import com.hmdp.service.IVoucherOrderService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Component;

import javax.annotation.PostConstruct;
import java.nio.charset.StandardCharsets;

/**
 * 生产端投递结果监听。
 *
 * <p>只靠 try/catch 抓不到两类失败，必须靠回调：</p>
 * <ol>
 *     <li><b>确认失败</b>（{@code ack=false}）：消息没到达交换机，例如交换机不存在、broker 内部错误</li>
 *     <li><b>退回</b>：消息到了交换机但路由不到任何队列，
 *         例如 routingKey 写错、队列被删。这类消息<b>不会进死信队列</b>，会被静默丢弃</li>
 * </ol>
 *
 * <p>两种情况都需要回补 Redis 预扣，否则库存会永久少卖。</p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SeckillPublishConfirmListener
        implements RabbitTemplate.ConfirmCallback, RabbitTemplate.ReturnCallback {

    private final RabbitTemplate rabbitTemplate;
    private final IVoucherOrderService voucherOrderService;
    private final ObjectMapper objectMapper;

    @PostConstruct
    public void init() {
        rabbitTemplate.setConfirmCallback(this);
        rabbitTemplate.setReturnCallback(this);
    }

    /**
     * 消息是否成功到达交换机。
     */
    @Override
    public void confirm(CorrelationData correlationData, boolean ack, String cause) {
        if (ack) {
            return;
        }
        String correlationId = correlationData == null ? null : correlationData.getId();
        log.error("消息未到达交换机，开始回补: correlationId={}, cause={}", correlationId, cause);

        if (correlationData instanceof SeckillCorrelationData) {
            SeckillCorrelationData data = (SeckillCorrelationData) correlationData;
            rollback(data.getVoucherId(), data.getUserId(),data.getOrderId());
        }
    }

    /**
     * 消息到达交换机但路由不到队列。
     *
     * <p>回调只给原始消息，因此从消息体反序列化出业务字段。</p>
     */
    @Override
    public void returnedMessage(Message message, int replyCode, String replyText,
                                String exchange, String routingKey) {
        String body = new String(message.getBody(), StandardCharsets.UTF_8);
        log.error("消息未路由到队列，开始回补: exchange={}, routingKey={}, replyCode={}, replyText={}, body={}",
                exchange, routingKey, replyCode, replyText, body);

        try {
            SeckillMessage seckillMessage = objectMapper.readValue(body, SeckillMessage.class);
            rollback(seckillMessage.getVoucherId(), seckillMessage.getUserId(), seckillMessage.getOrderId());
        } catch (Exception e) {
            log.error("退回消息解析失败，无法自动回补，需人工处理: body={}", body, e);
        }
    }

    private void rollback(Long voucherId, Long userId, Long orderId) {
        try {
            voucherOrderService.rollbackSeckill(voucherId, userId, orderId);
        } catch (Exception e) {
            log.error("消息投递失败后回补异常: voucherId={}, userId={}", voucherId, userId, e);
        }
    }
}
