package com.hmdp.service;

import com.baomidou.mybatisplus.extension.service.IService;
import com.hmdp.dto.Result;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.event.SeckillMessage;

import java.util.List;

/**
 * <p>
 *  服务类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
public interface IVoucherOrderService extends IService<VoucherOrder> {

    Result seckillVoucher(Long voucherId);

    /**
     * 批量建单：一批消息合并成一个事务，库存只扣一次。
     */
    void createOrdersFromMessages(List<SeckillMessage> messages);

    void rollbackSeckill(Long voucherId, Long userId, Long orderId);

    /**
     * 放弃一条 pending 意图：订单已存在则只销账，否则回补库存并销账。
     */
    void abandonPending(Long orderId, Long voucherId, Long userId);
}
