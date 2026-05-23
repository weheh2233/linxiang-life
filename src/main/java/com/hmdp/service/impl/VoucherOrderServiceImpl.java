package com.hmdp.service.impl;

import cn.hutool.core.bean.BeanUtil;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.dto.Result;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.utils.UserHolder;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.aop.framework.AopContext;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.connection.stream.*;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import javax.annotation.Resource;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Service
@Slf4j
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder> implements IVoucherOrderService {

    @Autowired
    private ISeckillVoucherService seckillVoucherService;
    @Resource
    private StringRedisTemplate stringRedisTemplate;
    @Autowired
    private RedisIdWorker redisIdWorker;
    @Resource
    private RedissonClient redissonClient;



    private static final DefaultRedisScript<Long> SECKILL_SCRIPT;

    static {
        SECKILL_SCRIPT = new DefaultRedisScript<>();
        SECKILL_SCRIPT.setLocation(new ClassPathResource("seckill.lua"));
        SECKILL_SCRIPT.setResultType(Long.class);
    }


    private static final ExecutorService SECKILL_ORDER_EXECUTOR = Executors.newSingleThreadExecutor();
    private IVoucherOrderService proxy;//代理对象
    private volatile boolean running = true; // 控制线程运行状态
    
    @PostConstruct//启动时执行
    private void init(){
        SECKILL_ORDER_EXECUTOR.submit(new VoucherOrderHandler()); //启动线程
    }

    @PreDestroy
    private void destroy(){
        running = false; // 停止线程循环
        SECKILL_ORDER_EXECUTOR.shutdown(); // 关闭线程池
        try {
            if (!SECKILL_ORDER_EXECUTOR.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS)) {
                SECKILL_ORDER_EXECUTOR.shutdownNow(); // 强制关闭
            }
        } catch (InterruptedException e) {
            SECKILL_ORDER_EXECUTOR.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    private class  VoucherOrderHandler implements Runnable{
        String queueName="stream.orders";
        
        @Override
        public void run() { //在线程里创建订单
          try {
              initConsumerGroup();
          } catch (Exception e) {
              log.error("初始化消费者组失败", e);
              return;
          }
          
          while(running){
            try {
                    List<MapRecord<String, Object,Object>> list=stringRedisTemplate.opsForStream().read(
                            Consumer.from("g1","c1"),
                            StreamReadOptions.empty().count(1).block(Duration.ofSeconds(2)),
                            StreamOffset.create(queueName, ReadOffset.lastConsumed())
                    );
                    if(list==null||list.isEmpty()){
                        continue;
                    }

              MapRecord<String, Object, Object> record=list.get(0);
                Map<Object,Object> values=record.getValue();
                VoucherOrder voucherOrder =BeanUtil.fillBeanWithMap(values,new VoucherOrder(),true);
                handleVoucherOrder(voucherOrder);

                    stringRedisTemplate.opsForStream().acknowledge(queueName,"g1",record.getId());
                } catch (Exception e){
                    log.error("处理订单异常",e);
                    if (running) {
                        handlePendingList();
                    }
                }
            }

        }

        private void initConsumerGroup() {
            try {
                stringRedisTemplate.opsForStream().createGroup(queueName, "g1");
                log.info("消费者组 g1 创建成功");
            } catch (Exception e) {
                log.warn("消费者组已存在或Stream不存在: {}", e.getMessage());
            }
        }

        private void handlePendingList(){
            while(running){
                try {
                    List<MapRecord<String, Object,Object>> list=stringRedisTemplate.opsForStream().read(
                            Consumer.from("g1","c1"),
                            StreamReadOptions.empty().count(1).block(Duration.ofSeconds(2)),
                            StreamOffset.create(queueName, ReadOffset.from("0"))
                    );
                    if(list==null||list.isEmpty()){
                        break;
                    }
                    MapRecord<String, Object, Object> record=list.get(0);
                    Map<Object,Object> values=record.getValue();
                    VoucherOrder voucherOrder =BeanUtil.fillBeanWithMap(values,new VoucherOrder(),true);
                    handleVoucherOrder(voucherOrder);
                    stringRedisTemplate.opsForStream().acknowledge(queueName,"g1",record.getId());
                } catch (Exception e){
                    log.error("处理pendingList异常",e);
                    break;
                }
            }
        }
    }


    private void handleVoucherOrder(VoucherOrder voucherOrder){ //这里的锁只是象征性的加一下
          Long userId =voucherOrder.getUserId();
        //创建锁对象
        RLock lock=redissonClient.getLock("lock:order:"+userId);
        boolean isLock=lock.tryLock();
        //判断锁是否获取成功
        if(!isLock) {
          log.error("不允许重复下单");
           return;
        }
        try {
             proxy.createVoucherOrder(voucherOrder);
        } finally {
            lock.unlock();
        }
    }

    /**
     *  秒杀优惠券
     * @param voucherId
     * @return
     */
    @Override
    public Result seckillVoucher(Long voucherId) {
        // 获取用户
        Long userId = UserHolder.getUser().getId();
        Long orderId = redisIdWorker.nextId("order");

        // 执行lua脚本：秒杀库存和一人一单放在lua中让redis执行
        Long result = stringRedisTemplate.execute(
                SECKILL_SCRIPT,
                Collections.emptyList(),
                voucherId.toString(), userId.toString(),String.valueOf(orderId)
        );
        int r = result.intValue();
        // 判断结果是否为0
        if (r != 0) {
            // 不为0，代表没有购买资格
            return Result.fail(r == 1 ? "库存不足" : "不能重复下单");
        }
            //获取代理对象
        proxy=(IVoucherOrderService) AopContext.currentProxy();
        return Result.ok(orderId);
    }




    /*  @Override
    public Result seckillVoucher(Long voucherId) {
        //查询优惠券
        SeckillVoucher seckillVoucher = seckillVoucherService.getById(voucherId);
        //判断秒杀是否开始
        if (seckillVoucher.getBeginTime().isAfter(LocalDateTime.now())) {
            return Result.fail("秒杀尚未开始");
        }
        //判断秒杀是否已经结束
        if (seckillVoucher.getEndTime().isBefore(LocalDateTime.now())) {
            return Result.fail("秒杀时间已经结束");
        }
        //判断库存是否充足
        if (seckillVoucher.getStock() < 1) {
            return Result.fail("库存不足");
        }

    Long userId = UserHolder.getUser().getId();
//        //创建锁对象
//        SimpleRedisLock lock = new SimpleRedisLock("order:" + userId, stringRedisTemplate);
        //获得锁
//        boolean isLock = lock.tryLock(1200);//锁的过期时间1200s
//创建锁对象
       RLock lock=redissonClient.getLock("lock:order:"+userId);
       boolean isLock=lock.tryLock();
        //判断锁是否获取成功
        if(!isLock) {
            return  Result.fail("不允许重复下单");
        }
        try {
            IVoucherOrderService proxy = (IVoucherOrderService) AopContext.currentProxy();
            return proxy.createVoucherOrder(voucherId);
        } finally {
            lock.unlock();
        }
        */


//          悲观锁法，但无法分布式控制锁
//	        synchronized (userId.toString().intern()) {
//        	            // 注意：如果我们使用this.createVoucherOrder，这样就能保证事务的特性，同时也控制了锁的力度。=>
//        	            // 但是还是存在问题，因为你调用的方法，其实是this.的方式调用的，事务管理想要生效，还得利用spring控制的代理对象来生效，所以这个地方我们需要使用spring代理对象来操作事务。
//               /* 《《《通过加锁可以解决单机情况下的一人一单安全问题，但是在集群情况下就不行了。【使用分布式锁来解决】》》》*/
//                // 获取代理对象（事务）
//        	            IVoucherOrderService proxy = (IVoucherOrderService) AopContext.currentProxy();
//        	            return proxy.createVoucherOrder(voucherId);
//        	        }
//        	        }




    /*
     * 如果使用synchronized(userId.toString().intern()){}方式写在方法内部，还是会存在问题。
     * 原因在于方法被spring的事务控制，如果你在方法内部加锁，可能会导致当前方法的事务还没有提交，锁已经释放了 也会导致问题。
     * 所以将锁加在方法外。
     */
	        @Transactional
	        public void createVoucherOrder(VoucherOrder voucherOrder) {
            //一人一单逻辑：使用悲观锁解决。
            Long userId = voucherOrder.getUserId();
    	        int count = query().eq("user_id", userId).eq("voucher_id", voucherOrder.getVoucherId()).count();
    	        //判断是否存在
    	        if (count > 0) {
        	            // 用户已经购买过了
        	            log.error("用户已经购买过一次！");
                        return;
        	        }

    	        //扣减库存：使用悲观锁version版本号，解决库存超卖问题
    	        boolean success = seckillVoucherService.update().setSql("stock = stock - 1")
	                .eq("voucher_id", voucherOrder.getVoucherId()).gt("stock", 0).update();
                    if (!success) {
                        log.error("库存不足");
                        return;
                    }     /*这一块相较于lua脚本操作的是数据库的数据*/


                    save(voucherOrder);

                }

}
