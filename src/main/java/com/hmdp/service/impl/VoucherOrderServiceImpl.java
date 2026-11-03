package com.hmdp.service.impl;

import cn.hutool.core.bean.BeanUtil;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.config.RabbitConfig;
import com.hmdp.dto.Result;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.event.SeckillMessage;
import com.hmdp.exception.DuplicateOrderException;
import com.hmdp.mapper.VoucherOrderMapper;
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
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Lazy;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.domain.Range;
import org.springframework.data.redis.connection.stream.*;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import javax.annotation.Resource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * <p>
 * 优惠券秒杀与订单服务，幂等控制：见 db/migration/V2__uk_user_voucher.sql
 * </p>
 *
 * 秒杀链路：
 * <ol>
 *     <li>{@code seckillVoucher} 用 Lua 脚本原子完成「库存校验 + 一人一单 + 扣减 + 写 Stream」</li>
 *     <li>后台线程用消费者组读取 Stream 并异步落库</li>
 *     <li>处理失败的消息留在 PEL 中，由定时任务重新投递</li>
 *     <li>重复消费由数据库唯一索引 uk_user_voucher 兜底</li>
 * </ol>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Service
@Slf4j
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder> implements IVoucherOrderService {

    @Resource
    private RabbitTemplate rabbitTemplate;

    /** 消费者组名 */
    private static final String GROUP_NAME = "g1";
    /** 一次扫描最多处理多少条 pending 消息 */
    private static final int PENDING_BATCH_SIZE = 10;
    /** 同一条消息最多投递几次，超过则放弃，避免无限重投 */
    private static final int MAX_DELIVERY_COUNT = 3;
    /** 扫描 PEL 的间隔（秒） */
    private static final long PENDING_SCAN_INTERVAL_SECONDS = 10L;

    /** 防止主循环与定时任务同时扫描 PEL */
    private static final AtomicBoolean PENDING_SCAN_RUNNING = new AtomicBoolean(false);

    private static final DefaultRedisScript<Long> SECKILL_SCRIPT;

    /** 下单彻底失败时回补库存与下单资格的脚本 */
    private static final DefaultRedisScript<Long> ROLLBACK_SCRIPT;

    static {
        SECKILL_SCRIPT = new DefaultRedisScript<>();
        SECKILL_SCRIPT.setLocation(new ClassPathResource("seckill.lua"));
        SECKILL_SCRIPT.setResultType(Long.class);

        ROLLBACK_SCRIPT = new DefaultRedisScript<>();
        ROLLBACK_SCRIPT.setLocation(new ClassPathResource("rollback.lua"));
        ROLLBACK_SCRIPT.setResultType(Long.class);
    }

    private static final ExecutorService SECKILL_ORDER_EXECUTOR = Executors.newSingleThreadExecutor();

    /** 守护线程，不阻止 JVM 退出 */
    private static final ScheduledExecutorService PENDING_SCAN_EXECUTOR =
            Executors.newSingleThreadScheduledExecutor(r -> {
                Thread thread = new Thread(r, "pending-scan");
                thread.setDaemon(true);
                return thread;
            });

    @Autowired
    private ISeckillVoucherService seckillVoucherService;

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Autowired
    private RedisIdWorker redisIdWorker;

    @Resource
    private RedissonClient redissonClient;

    /**
     * 自身代理。
     *
     * <p>定时扫描任务可能在没有任何秒杀请求时就开始处理 PEL 里的消息，
     * 此时 AopContext.currentProxy() 取不到代理对象（它只在被代理方法内部有效），
     * 因此改为启动时注入。必须加 @Lazy，否则 Spring 会判定为循环依赖。</p>
     */
    @Autowired
    @Lazy
    private IVoucherOrderService selfProxy;

    /** 多实例部署时必须唯一，否则消费者组会把两个实例当成同一个消费者 */
    @Value("${hmdp.mq.consumer-name:c1}")
    private String consumerName;

    private volatile boolean running = true;

    @PostConstruct
    private void init() {
        VoucherOrderHandler handler = new VoucherOrderHandler();
        SECKILL_ORDER_EXECUTOR.submit(handler);

        // 定期扫描 PEL，回收「已投递但未确认」的消息
        PENDING_SCAN_EXECUTOR.scheduleWithFixedDelay(() -> {
            try {
                handler.handlePendingList();
            } catch (Exception e) {
                log.error("扫描 PEL 异常", e);
            }
        }, PENDING_SCAN_INTERVAL_SECONDS, PENDING_SCAN_INTERVAL_SECONDS, TimeUnit.SECONDS);

        log.info("秒杀订单消费者已启动, group={}, consumerName={}", GROUP_NAME, consumerName);
    }

    @PreDestroy
    private void destroy() {
        running = false;
        PENDING_SCAN_EXECUTOR.shutdownNow();
        SECKILL_ORDER_EXECUTOR.shutdown();
        try {
            if (!SECKILL_ORDER_EXECUTOR.awaitTermination(5, TimeUnit.SECONDS)) {
                SECKILL_ORDER_EXECUTOR.shutdownNow();
            }
        } catch (InterruptedException e) {
            SECKILL_ORDER_EXECUTOR.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Stream 消费者：主循环消费新消息，定时任务回收卡住的消息。
     */
    private class VoucherOrderHandler implements Runnable {

        private final String queueName = "stream.orders";

        /** 正在处理的消息 ID（形如 1698765432100-0），扫描任务读到它时跳过 */
        private volatile String processingId;

        @Override
        public void run() {
            try {
                initConsumerGroup();
            } catch (Exception e) {
                log.error("初始化消费者组失败", e);
                return;
            }

            while (running) {
                try {
                    // ">" 表示只读取从未投递过的新消息
                    List<MapRecord<String, Object, Object>> records = stringRedisTemplate.opsForStream().read(
                            Consumer.from(GROUP_NAME, consumerName),
                            StreamReadOptions.empty().count(1).block(Duration.ofSeconds(2)),
                            StreamOffset.create(queueName, ReadOffset.lastConsumed())
                    );
                    if (records == null || records.isEmpty()) {
                        continue;
                    }
                    handleRecord(records.get(0));
                } catch (Exception e) {
                    // 处理失败的消息不 ACK，会留在 PEL 中，由定时扫描任务重投
                    log.error("处理订单异常", e);
                }
            }
        }

        private void initConsumerGroup() {
            try {
                stringRedisTemplate.opsForStream().createGroup(queueName, GROUP_NAME);
                log.info("消费者组 {} 创建成功", GROUP_NAME);
            } catch (Exception e) {
                // 组已存在时会抛异常，属于正常情况
                log.warn("消费者组已存在或 Stream 不存在: {}", e.getMessage());
            }
        }

        /**
         * 处理一条消息：反序列化 -> 建单 -> XACK。
         *
         * <p>只有建单成功才会 ACK；抛异常则不 ACK，消息留在 PEL 中等待重投。</p>
         */
        private void handleRecord(MapRecord<String, Object, Object> record) {
            processingId = record.getId().getValue();
            try {
                Map<Object, Object> values = record.getValue();
                VoucherOrder voucherOrder = BeanUtil.fillBeanWithMap(values, new VoucherOrder(), true);
                handleVoucherOrder(voucherOrder);
                stringRedisTemplate.opsForStream().acknowledge(queueName, GROUP_NAME, record.getId());
            } finally {
                processingId = null;
            }
        }

        /**
         * 扫描 PEL，把「已投递但未确认」的消息重新投递。
         *
         * <p>主循环用 ">" 只能读到新消息，消费到一半失败的会一直留在 PEL 里。</p>
         *
         * <p>注意：XCLAIM 需要 spring-data-redis 2.7+，本项目锁在 2.6.2（为了 GEO 搜索），
         * 因此这里用 XREADGROUP 的「历史读取」语义：指定具体 ID 而不是 ">" 时，
         * 返回的是当前消费者自己 PEL 里的消息。单实例场景下效果等价。</p>
         */
        private void handlePendingList() {
            if (!PENDING_SCAN_RUNNING.compareAndSet(false, true)) {
                return;
            }
            try {
                // 1. 查 PEL，拿到每条消息的投递次数（只有 ID，没有业务字段）
                PendingMessages pendingMessages = stringRedisTemplate.opsForStream()
                        .pending(queueName, Consumer.from(GROUP_NAME, consumerName),
                                Range.unbounded(), PENDING_BATCH_SIZE);
                if (pendingMessages.isEmpty()) {
                    return;
                }

                Map<String, Long> deliveryCountMap = new HashMap<>();
                for (PendingMessage pendingMessage : pendingMessages) {
                    deliveryCountMap.put(pendingMessage.getId().getValue(),
                            pendingMessage.getTotalDeliveryCount());
                }

                // 2. 读自己的 PEL，拿到消息体（业务字段在这里）
                List<MapRecord<String, Object, Object>> records = stringRedisTemplate.opsForStream().read(
                        Consumer.from(GROUP_NAME, consumerName),
                        StreamReadOptions.empty().count(PENDING_BATCH_SIZE),
                        StreamOffset.create(queueName, ReadOffset.from("0"))
                );
                if (records == null || records.isEmpty()) {
                    return;
                }

                // 3. 两边数据都齐了，再决策
                for (MapRecord<String, Object, Object> orderRecord : records) {
                    String recordId = orderRecord.getId().getValue();
                    Long deliveryCount = deliveryCountMap.get(recordId);
                    if (deliveryCount == null) {
                        // 不在本轮 PEL 查询结果里，跳过
                        continue;
                    }

                    // 主循环正在处理这条消息，交给主循环，别抢
                    if (processingId != null && processingId.equals(recordId)) {
                        continue;
                    }

                    VoucherOrder order = BeanUtil.fillBeanWithMap(
                            orderRecord.getValue(), new VoucherOrder(), true);

                    if (deliveryCount >= MAX_DELIVERY_COUNT) {
                        // 彻底失败：回补库存和下单资格，然后确认消息，不再重投
                        rollbackSeckill(order.getVoucherId(), order.getUserId());
                        stringRedisTemplate.opsForStream()
                                .acknowledge(queueName, GROUP_NAME, orderRecord.getId());
                        log.error("消息重投次数超限，放弃处理: id={}, count={}, voucherId={}, userId={}",
                                recordId, deliveryCount, order.getVoucherId(), order.getUserId());
                        continue;
                    }

                    try {
                        handleRecord(orderRecord);
                    } catch (Exception e) {
                        // 不 ACK，下一轮继续重投（投递次数自动 +1）
                        log.error("重投消息处理失败: id={}", recordId, e);
                    }
                }
            } finally {
                PENDING_SCAN_RUNNING.set(false);
            }
        }
    }

    /**
     * 回补秒杀预扣：把库存 +1 并把用户从已下单集合里移除。
     *
     * <p>脚本内部用 SREM 的返回值做幂等判断，重复调用不会导致库存虚增。</p>
     */
    private void rollbackSeckill(Long voucherId, Long userId) {
        if (voucherId == null || userId == null) {
            log.error("回补失败，消息体缺少字段: voucherId={}, userId={}", voucherId, userId);
            return;
        }

        Long result = stringRedisTemplate.execute(
                ROLLBACK_SCRIPT,
                Arrays.asList(RedisConstants.SECKILL_STOCK_KEY + voucherId,
                        RedisConstants.SECKILL_ORDER_KEY + voucherId),
                userId.toString());

        if (result != null && result == 1L) {
            log.warn("下单彻底失败，已回补库存: voucherId={}, userId={}", voucherId, userId);
        } else {
            log.warn("无需回补（可能已回补过）: voucherId={}, userId={}", voucherId, userId);
        }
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
            // 唯一索引兜底命中：该用户对这张券已下过单，属于幂等场景，直接确认消息
            log.warn("重复订单消息已忽略: {}", e.getMessage());
        } finally {
            lock.unlock();
        }
    }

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

        // Lua 内原子完成：库存判断、一人一单判断、扣库存、记录下单用户、写入 Stream
        Long result = stringRedisTemplate.execute(
                SECKILL_SCRIPT,
                Collections.emptyList(),
                voucherId.toString(), userId.toString(), String.valueOf(orderId), String.valueOf(System.currentTimeMillis())
        );
        if (result == null) {
            log.error("秒杀脚本执行失败, voucherId={}", voucherId);
            return Result.fail("系统繁忙，请稍后再试");
        }
        int r = result.intValue();
        if (r == 0){
            try {
                rabbitTemplate.convertAndSend(
                        RabbitConfig.SECKILL_EXCHANGE,
                        RabbitConfig.SECKILL_BINDING_KEY,
                        new SeckillMessage(orderId,voucherId,userId)
                        );
            } catch (Exception e) {
                log.error("秒杀消息发送失败", e);
                rollbackSeckill(voucherId, userId);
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
                log.warn("券 {} 未预热", voucherId);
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



    @Override
    public void createOrderFromMessage(SeckillMessage message) {
        VoucherOrder order = new VoucherOrder();
        order.setId(message.getOrderId());          // ← 必须设，见下
        order.setUserId(message.getUserId());
        order.setVoucherId(message.getVoucherId());
        handleVoucherOrder(order);                  // 里面有锁 + 事务
    }
}
