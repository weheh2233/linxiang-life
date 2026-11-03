# 秒杀链路的旧实现对照（学习笔记）

原 `VoucherOrderServiceImpl` 里注释保留的几种历史写法，挪到这里存档，代码本身已清理。

---

## 1. 早期版本：查库 + 悲观锁（synchronized）

```java
@Override
public Result seckillVoucher(Long voucherId) {
    // 查询优惠券
    SeckillVoucher seckillVoucher = seckillVoucherService.getById(voucherId);
    // 判断秒杀是否开始
    if (seckillVoucher.getBeginTime().isAfter(LocalDateTime.now())) {
        return Result.fail("秒杀尚未开始");
    }
    // 判断秒杀是否已经结束
    if (seckillVoucher.getEndTime().isBefore(LocalDateTime.now())) {
        return Result.fail("秒杀时间已经结束");
    }
    // 判断库存是否充足
    if (seckillVoucher.getStock() < 1) {
        return Result.fail("库存不足");
    }

    Long userId = UserHolder.getUser().getId();
    synchronized (userId.toString().intern()) {
        // 如果使用 this.createVoucherOrder，事务不会生效，
        // 需要通过 Spring 代理对象调用
        IVoucherOrderService proxy = (IVoucherOrderService) AopContext.currentProxy();
        return proxy.createVoucherOrder(voucherId);
    }
}
```

**问题**：

- `synchronized` 只在单机内有效，集群下完全失效
- 锁加在方法内部会导致「事务还没提交，锁已经释放」

**结论**：所以后来改成在方法外部加锁，并换成分布式锁。

---

## 2. 中期版本：Redisson 分布式锁

```java
Long userId = UserHolder.getUser().getId();
RLock lock = redissonClient.getLock("lock:order:" + userId);
boolean isLock = lock.tryLock();
if (!isLock) {
    return Result.fail("不允许重复下单");
}
try {
    IVoucherOrderService proxy = (IVoucherOrderService) AopContext.currentProxy();
    return proxy.createVoucherOrder(voucherId);
} finally {
    lock.unlock();
}
```

**问题**：每个请求都要查库、加锁，并发能力被数据库锁死了。

**结论**：所以把「库存校验 + 一人一单」前移到 Lua 脚本里，异步下单。

---

## 3. 为什么要用代理对象

> 如果使用 `this.createVoucherOrder()`，事务不生效。
>
> 因为事务是由 Spring AOP 实现的，`this` 是原始对象，不经过代理；
> 必须通过容器里的代理对象调用，事务拦截器才会生效。

早期写法是 `AopContext.currentProxy()`，需要启动类开启：

```java
@EnableAspectJAutoProxy(exposeProxy = true)
```

但 `AopContext` 只能在**被代理方法内部**调用才有效。异步线程里调用会拿不到，抛出
`IllegalStateException: Cannot find current proxy`。

因此当前实现改为 `@Lazy` 自注入，拿一个始终可用的代理：

```java
@Autowired
@Lazy
private IVoucherOrderService selfProxy;
```
