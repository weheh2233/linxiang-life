package com.hmdp.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.config.RabbitConfig;
import com.hmdp.dto.Result;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.event.SeckillMessage;
import com.hmdp.exception.DuplicateOrderException;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.mq.SeckillCorrelationData;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.utils.RedisConstants;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.utils.UserHolder;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Lazy;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import javax.annotation.Resource;
import java.util.Arrays;
import java.util.Collections;

/**
 * <p>
 * 优惠券秒杀与订单服务
 * </p>
 *
 * 秒杀链路：
 * <ol>
 *     <li>{@code seckillVoucher} 用 Lua 脚本原子完成「时间校验 + 一人一单 + 库存校验 + 预扣」</li>
 *     <li>预扣成功后发送 RabbitMQ 消息，真正的建单由 {@code SeckillOrderConsumer} 异步完成</li>
 *     <li>发送失败立即回补 Redis 预扣，避免库存少卖</li>
 *     <li>重复消费由 count 校验与数据库唯一索引 uk_user_voucher 兜底</li>
 * </ol>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Service
@Slf4j
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder> implements IVoucherOrderService {

    private static final DefaultRedisScript<Long> SECKILL_SCRIPT;

    /** 下单失败时回补库存与下单资格的脚本 */
    private static final DefaultRedisScript<Long> ROLLBACK_SCRIPT;

    static {
        SECKILL_SCRIPT = new DefaultRedisScript<>();
        SECKILL_SCRIPT.setLocation(new ClassPathResource("seckill.lua"));
        SECKILL_SCRIPT.setResultType(Long.class);

        ROLLBACK_SCRIPT = new DefaultRedisScript<>();
        ROLLBACK_SCRIPT.setLocation(new ClassPathResource("rollback.lua"));
        ROLLBACK_SCRIPT.setResultType(Long.class);
    }

    @Autowired
    private ISeckillVoucherService seckillVoucherService;

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Autowired
    private RedisIdWorker redisIdWorker;

    @Resource
    private RedissonClient redissonClient;

    @Resource
    private RabbitTemplate rabbitTemplate;

    /**
     * 自身代理。
     *
     * <p>消费者在 RabbitMQ 监听线程里调用建单逻辑，此时 {@code AopContext.currentProxy()}
     * 取不到代理对象（它只在被代理方法内部有效），因此改为启动时注入。
     * 必须加 {@code @Lazy}，否则 Spring 会判定为循环依赖。</p>
     */
    @Autowired
    @Lazy
    private IVoucherOrderService selfProxy;

    /**
     * 秒杀优惠券：只在 Redis 中完成校验与预扣，真正的建单由消费者异步完成。
     *
     * @param voucherId 优惠券 id
     * @return 成功时返回订单 id，前端可据此轮询订单状态
     */
    @Override
    public Result seckillVoucher(Long voucherId) {
        Long userId = UserHolder.getUser().getId();
        Long orderId = redisIdWorker.nextId("order");

        // Lua 内原子完成：时间校验、一人一单、库存校验、扣减库存并记录下单用户
        Long result = stringRedisTemplate.execute(
                SECKILL_SCRIPT,
                Collections.emptyList(),
                voucherId.toString(), userId.toString(),
                String.valueOf(orderId), String.valueOf(System.currentTimeMillis())
        );
        if (result == null) {
            log.error("秒杀脚本执行失败, voucherId={}", voucherId);
            return Result.fail("系统繁忙，请稍后再试");
        }

        int r = result.intValue();
        if (r == 0) {
            try {
                rabbitTemplate.convertAndSend(
                        RabbitConfig.SECKILL_EXCHANGE,
                        RabbitConfig.SECKILL_BINDING_KEY,
                        new SeckillMessage(orderId, voucherId, userId),
                        // 携带业务字段，确认失败时才能回补
                        new SeckillCorrelationData(orderId.toString(), voucherId, userId));
            } catch (Exception e) {
                // 发送失败：Redis 已经预扣，必须回补，否则库存少卖
                log.error("秒杀消息发送失败, voucherId={}, userId={}", voucherId, userId, e);
                selfProxy.rollbackSeckill(voucherId, userId);
                return Result.fail("系统繁忙，请稍后再试");
            }
            return Result.ok(orderId);
        }

        switch (r) {
            case 1:
                return Result.fail("库存不足");
            case 2:
                return Result.fail("不能重复下单");
            case 3:
                log.warn("券 {} 未预热，检查预热任务是否执行", voucherId);
                return Result.fail("活动尚未开放");
            case 4:
                return Result.fail("活动未开始");
            case 5:
                return Result.fail("活动已结束");
            default:
                return Result.fail("系统繁忙，请稍后再试");
        }
    }

    /**
     * 由消费者调用：把消息转换成订单实体并建单。
     */
    @Override
    public void createOrderFromMessage(SeckillMessage message) {
        VoucherOrder order = new VoucherOrder();
        // 主键使用秒杀时生成的 orderId（实体是 IdType.INPUT，不会自动生成），
        // 保证前端拿到的订单号和数据库里的主键一致
        order.setId(message.getOrderId());
        order.setUserId(message.getUserId());
        order.setVoucherId(message.getVoucherId());
        handleVoucherOrder(order);
    }

    /**
     * 加锁后通过代理对象调用事务方法，保证同一用户不会并发建单。
     */
    private void handleVoucherOrder(VoucherOrder voucherOrder) {
        Long userId = voucherOrder.getUserId();
        RLock lock = redissonClient.getLock("lock:order:" + userId);
        boolean isLock = lock.tryLock();
        if (!isLock) {
            log.error("不允许重复下单: userId={}", userId);
            return;
        }
        try {
            selfProxy.createVoucherOrder(voucherOrder);
        } catch (DuplicateOrderException e) {
            // 唯一索引兜底命中：该用户对这张券已下过单，属于幂等场景，正常结束即可
            log.warn("重复订单消息已忽略: {}", e.getMessage());
        } finally {
            lock.unlock();
        }
    }

    /**
     * 真正的建单逻辑，必须在事务中执行，因此通过代理对象调用。
     */
    @Override
    @Transactional
    public void createVoucherOrder(VoucherOrder voucherOrder) {
        Long userId = voucherOrder.getUserId();
        Long voucherId = voucherOrder.getVoucherId();

        // 幂等预检（唯一索引是最后一道防线，这里先做廉价过滤）
        int count = query().eq("user_id", userId).eq("voucher_id", voucherId).count();
        if (count > 0) {
            log.error("用户已经购买过一次: userId={}, voucherId={}", userId, voucherId);
            return;
        }

        // 扣减数据库库存，乐观锁写法：stock > 0 才更新
        boolean success = seckillVoucherService.update().setSql("stock = stock - 1")
                .eq("voucher_id", voucherId).gt("stock", 0).update();
        if (!success) {
            log.error("库存不足: voucherId={}", voucherId);
            return;
        }

        try {
            save(voucherOrder);
        } catch (DuplicateKeyException e) {
            // 并发下两个线程都可能通过上面的 count 校验，由唯一索引兜底
            log.warn("唯一索引拦截重复订单: userId={}, voucherId={}", userId, voucherId);
            throw new DuplicateOrderException(userId, voucherId);
        }
    }

    /**
     * 回补秒杀预扣：库存 +1，并把用户从「已下单集合」中移除。
     *
     * <p>脚本内部用 SREM 的返回值做幂等判断，重复调用不会导致库存虚增。</p>
     */
    @Override
    public void rollbackSeckill(Long voucherId, Long userId) {
        if (voucherId == null || userId == null) {
            log.error("回补失败，参数不完整: voucherId={}, userId={}", voucherId, userId);
            return;
        }

        Long result = stringRedisTemplate.execute(
                ROLLBACK_SCRIPT,
                Arrays.asList(RedisConstants.SECKILL_STOCK_KEY + voucherId,
                        RedisConstants.SECKILL_ORDER_KEY + voucherId),
                userId.toString());

        if (result != null && result == 1L) {
            log.warn("下单失败，已回补库存: voucherId={}, userId={}", voucherId, userId);
        } else {
            log.warn("无需回补（可能已回补过）: voucherId={}, userId={}", voucherId, userId);
        }
    }
}
