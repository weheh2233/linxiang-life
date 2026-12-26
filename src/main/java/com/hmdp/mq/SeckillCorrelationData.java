package com.hmdp.mq;

import lombok.Getter;
import org.springframework.amqp.rabbit.connection.CorrelationData;

/**
 * 携带业务字段的消息关联数据。
 *
 * <p>RabbitMQ 的确认是异步回调的，回调里只能拿到 CorrelationData，
 * 拿不到原始消息对象。因此把回补需要的 voucherId / userId 挂在上面。</p>
 */
@Getter
public class SeckillCorrelationData extends CorrelationData {
    private final Long orderId;
    private final Long voucherId;
    private final Long userId;

    public SeckillCorrelationData(Long orderId, Long voucherId, Long userId) {
        super(String.valueOf(orderId));
        this.orderId = orderId;
        this.voucherId = voucherId;
        this.userId = userId;
    }
}
