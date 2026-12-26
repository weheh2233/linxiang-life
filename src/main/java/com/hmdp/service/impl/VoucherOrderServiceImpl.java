package com.hmdp.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.config.RabbitConfig;
import com.hmdp.dto.Result;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.event.SeckillMessage;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.mq.SeckillCorrelationData;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.utils.RedisConstants;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.utils.UserHolder;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Lazy;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import javax.annotation.Resource;
import java.util.*;
import java.util.stream.Collectors;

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

    /** Redis 库存与 DB 不一致时，以 DB 为准纠偏的脚本 */
    private static final DefaultRedisScript<Long> CORRECT_SCRIPT;

    static {
        SECKILL_SCRIPT = new DefaultRedisScript<>();
        SECKILL_SCRIPT.setLocation(new ClassPathResource("seckill.lua"));
        SECKILL_SCRIPT.setResultType(Long.class);

        ROLLBACK_SCRIPT = new DefaultRedisScript<>();
        ROLLBACK_SCRIPT.setLocation(new ClassPathResource("rollback.lua"));
        ROLLBACK_SCRIPT.setResultType(Long.class);

        CORRECT_SCRIPT = new DefaultRedisScript<>();
        CORRECT_SCRIPT.setLocation(new ClassPathResource("stock-correct.lua"));
        CORRECT_SCRIPT.setResultType(Long.class);
    }

    @Autowired
    private ISeckillVoucherService seckillVoucherService;

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Autowired
    private RedisIdWorker redisIdWorker;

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

        // Lua 内原子完成：时间校验、一人一单、库存校验、扣减库存并记录下单用户、zset记录意图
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
                        new SeckillCorrelationData(orderId, voucherId, userId));
            } catch (Exception e) {
                // 发送失败：Redis 已经预扣，必须回补，否则库存少卖
                log.error("秒杀消息发送失败, voucherId={}, userId={}", voucherId, userId, e);
                selfProxy.rollbackSeckill(voucherId, userId, orderId);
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
     * 由消费者调用：一批消息合并成一个事务落库。
     *
     * <p>和「每条消息一次事务」相比，省掉的是两样东西：
     * 每次提交的两次 fsync，以及每单一次的行锁获取。批里 50 条只付一次。</p>
     *
     * <p><b>顺序很关键</b>：先扣库存再插订单。这样库存扣不动时一条订单都没插，
     * 整个方法可以正常返回（不抛异常、不重投），不会出现「订单进了库但库存没扣」。</p>
     */
    @Override
    @Transactional(rollbackFor = Exception.class)
    public void createOrdersFromMessages(List<SeckillMessage> messages) {
        if (messages == null || messages.isEmpty()) {
            return;
        }

        // 一批里可能混了多张券（队列和 buffer 都是共享的），必须按券分组
        Map<Long, List<SeckillMessage>> byVoucher=messages.stream()
                .collect(Collectors.groupingBy(SeckillMessage::getVoucherId,
                        LinkedHashMap::new,
                        Collectors.toList()));

        for (Map.Entry<Long, List<SeckillMessage>> entry : byVoucher.entrySet()) {
            createOrdersForVoucher(entry.getKey(),entry.getValue());
        }


    }

    private void createOrdersForVoucher(Long voucherId, List<SeckillMessage> group) {
        // 组内按 userId 去重（relay 重投会产生同一用户多条）
        Map<Long,SeckillMessage> unique=new LinkedHashMap<>();
        for (SeckillMessage m : group) {
            unique.putIfAbsent(m.getUserId(),m);
        }
        Set<Long> existed=query()
                .eq("voucher_id", voucherId)
                .in("user_id", unique.keySet())
                .list()
                .stream()
                .map(VoucherOrder::getUserId)
                .collect(Collectors.toSet());

        List<VoucherOrder> orders = new ArrayList<>(unique.size());
        for(SeckillMessage m : unique.values()){
            if(existed.contains(m.getUserId())){
                continue;
            }
            VoucherOrder order = new VoucherOrder();
            order.setId(m.getOrderId());
            order.setUserId(m.getUserId());
            order.setVoucherId(m.getVoucherId());
            orders.add(order);
        }

        // 整组都是重复消息：只销这一组
        if (orders.isEmpty()) {
            settleAll(group);
            return;
        }

        int k = orders.size();
        boolean ok = seckillVoucherService.update()
                .setSql("stock = stock - " + k)
                .eq("voucher_id", voucherId)
                .ge("stock", k)
                .update();

        if (!ok) {
            log.error("批量扣库存失败，按 DB 纠偏: voucherId={}, k={}", voucherId, k);
            for (VoucherOrder order : orders) {
                correctStock(voucherId, order.getUserId(), order.getId());
            }
            settleAll(group);   // 只销这一组，别的组的 pending 不能碰
            return;
        }
    //数据库批量保存订单
        saveBatch(orders);

        // 成功组在提交后销自己这一组
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                settleAll(group);
            }
        });

    }

    /**
     * 批量销账：把这一批意图从 outbox 里删掉。
     */
    private void settleAll(List<SeckillMessage> messages) {
        for (SeckillMessage message : messages) {
            clearPending(message.getOrderId(), message.getVoucherId(), message.getUserId());
        }
    }

    /**
     * 回补秒杀预扣：库存 +1，并把用户从「已下单集合」中移除。
     *
     * <p>脚本内部用 SREM 的返回值做幂等判断，重复调用不会导致库存虚增。</p>
     */
    @Override
    public void rollbackSeckill(Long voucherId, Long userId, Long orderId) {
        if (voucherId == null || userId == null || orderId == null) {
            log.error("回补失败，参数不完整: voucherId={}, userId={}, orderId={}",
                    voucherId, userId, orderId);
            return;
        }

        Long result = stringRedisTemplate.execute(
                ROLLBACK_SCRIPT,
                Arrays.asList(
                        RedisConstants.SECKILL_STOCK_KEY + voucherId,
                        RedisConstants.SECKILL_ORDER_KEY + voucherId,
                        RedisConstants.SECKILL_PENDING_KEY),
                userId.toString(),
                pendingMember(orderId,voucherId,userId));

        if (result != null && result == 1L) {
            log.warn("下单失败，已回补库存: voucherId={}, userId={}", voucherId, userId);
        } else {
            log.warn("无需回补（可能已回补过）: voucherId={}, userId={}", voucherId, userId);
        }
    }

    @Override
    public void abandonPending(Long orderId, Long voucherId, Long userId) {
        // 关键：订单可能早就建好了，只是销账失败，这时绝不能回补
        if (getById(orderId) != null) {
            log.warn("pending 超限但订单已存在，仅销账: orderId={}, voucherId={}, userId={}",
                    orderId, voucherId, userId);
            clearPending(orderId, voucherId, userId);
            return;
        }
        rollbackSeckill(voucherId, userId, orderId);
        String member=pendingMember(orderId,voucherId,userId);
        stringRedisTemplate.opsForHash().delete(RedisConstants.SECKILL_PENDING_RETRY_KEY, member);
    }


    /**
     * Redis 库存与 DB 不一致时的纠偏：以 MySQL 为准重设 Redis 库存，
     * 并清掉这次预扣留下的全部痕迹。
     *
     * <p>为什么不回补：能走到这里说明 DB 已经扣不出库存而 Redis 还有，
     * 即 Redis 多算。把多算的那一张再加回去只会让偏差持续存在，
     * 系统永远收敛不了，每个用户都会拿到一个永远查不到的订单号。</p>
     */
    private void correctStock(Long voucherId, Long userId, Long orderId) {
        Integer stock=seckillVoucherService.selectStockForUpdate(voucherId);
        int dbStock = stock == null ? 0 : stock;
        stringRedisTemplate.execute(
                CORRECT_SCRIPT,
                Arrays.asList(
                        RedisConstants.SECKILL_STOCK_KEY + voucherId,
                        RedisConstants.SECKILL_ORDER_KEY + voucherId,
                        RedisConstants.SECKILL_PENDING_KEY,
                        RedisConstants.SECKILL_PENDING_RETRY_KEY),
                String.valueOf(dbStock),
                userId.toString(),
                pendingMember(orderId, voucherId, userId));

        log.error("已按 DB 库存纠偏: voucherId={}, dbStock={}, userId={}", voucherId, dbStock, userId);
    }

   private static String pendingMember(Long orderId,Long voucherId,Long userId) {
       //与seckill.lua保持一致
       return orderId + ":" + voucherId + ":" + userId;
   }



    private void clearPending(Long orderId, Long voucherId, Long userId) {
        String member = pendingMember(orderId, voucherId, userId);
        try {
            stringRedisTemplate.opsForZSet().remove(RedisConstants.SECKILL_PENDING_KEY, member);
            stringRedisTemplate.opsForHash().delete(RedisConstants.SECKILL_PENDING_RETRY_KEY, member);
        } catch (Exception e) {
            log.error("销账失败，等待 relay 重投: orderId={}, voucherId={}, userId={}",
                    orderId, voucherId, userId, e);
        }
    }


}

