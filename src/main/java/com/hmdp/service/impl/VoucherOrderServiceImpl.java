package com.hmdp.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.dto.Result;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.utils.UserHolder;
import org.springframework.aop.framework.AopContext;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Service
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder> implements IVoucherOrderService {

    @Autowired
    private ISeckillVoucherService seckillVoucherService;

    @Autowired
    private RedisIdWorker redisIdWorker;

    @Override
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
	        synchronized (userId.toString().intern()) {
        	            // 注意：如果我们使用this.createVoucherOrder，这样就能保证事务的特性，同时也控制了锁的力度。=>
        	            // 但是还是存在问题，因为你调用的方法，其实是this.的方式调用的，事务管理想要生效，还得利用spring控制的代理对象来生效，所以这个地方我们需要使用spring代理对象来操作事务。
               /* 《《《通过加锁可以解决单机情况下的一人一单安全问题，但是在集群情况下就不行了。【使用分布式锁来解决】》》》*/
                // 获取代理对象（事务）
        	            IVoucherOrderService proxy = (IVoucherOrderService) AopContext.currentProxy();
        	            return proxy.createVoucherOrder(voucherId);
        	        }
	    }
        /*
        * 如果使用synchronized(userId.toString().intern()){}方式写在方法内部，还是会存在问题。
            * 原因在于方法被spring的事务控制，如果你在方法内部加锁，可能会导致当前方法的事务还没有提交，锁已经释放了 也会导致问题。
            * 所以将锁加在方法外。
            */
        @Override
	        @Transactional
	        public Result createVoucherOrder(Long voucherId) {
            //一人一单逻辑：使用悲观锁解决。
            Long userId = UserHolder.getUser().getId();
    	        int count = query().eq("user_id", userId).eq("voucher_id", voucherId).count();
    	        //判断是否存在
    	        if (count > 0) {
        	            // 用户已经购买过了
        	            return Result.fail("用户已经购买过一次！");
        	        }

    	        //扣减库存：使用悲观锁version版本号，解决库存超卖问题
    	        boolean success = seckillVoucherService.update().setSql("stock = stock - 1")
    	                .eq("voucher_id", voucherId).gt("stock", 0).update();
                    if (!success) {
                        return Result.fail("库存不足");
                    }
                    //创建订单
                    VoucherOrder voucherOrder = new VoucherOrder();
                    // 6.1.订单id
                    long orderId = redisIdWorker.nextId("order");
                    voucherOrder.setId(orderId);
                    // 6.2.用户id
                    voucherOrder.setUserId(userId);
                    // 6.3.代金券id
                    voucherOrder.setVoucherId(voucherId);
                    save(voucherOrder);
                    //返回订单id
                    return Result.ok(orderId);
                }

}
