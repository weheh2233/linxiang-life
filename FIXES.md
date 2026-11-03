# 改造记录

记录对原始黑马点评项目做的针对性改动。每一条都说明了「原来的问题」「为什么改」「怎么验证」。

---

## D3：为优惠券订单表补充一人一单唯一约束

### 原来的问题

`tb_voucher_order` 只有主键索引。秒杀链路的一人一单完全依赖两处应用层校验：

1. `seckill.lua` 中的 `SISMEMBER` + `SADD`
2. `createVoucherOrder()` 中的 `count()` 查询

这两处都**不是原子的**：Lua 校验与数据库写入之间隔着消息队列；`count()` 与 `save()` 之间也存在窗口。一旦 Redis 数据丢失、消费重试或并发消费，数据库就会产生重复订单。

### 改动

| 文件 | 内容 |
|---|---|
| `src/main/resources/db/hmdp.sql` | 建表语句增加 `UNIQUE INDEX uk_user_voucher(user_id, voucher_id)` |
| `src/main/resources/db/migration/V2__uk_user_voucher.sql` | 已建库的增量脚本，含执行前的重复数据检查与清理语句 |
| `com/hmdp/exception/DuplicateOrderException.java` | 新增业务异常，标识「幂等场景」 |
| `VoucherOrderServiceImpl#createVoucherOrder` | 捕获 `DuplicateKeyException`，抛 `DuplicateOrderException`，使事务回滚（连带回滚库存扣减） |
| `VoucherOrderServiceImpl#handleVoucherOrder` | 捕获 `DuplicateOrderException` 并记录日志，消费端按幂等成功处理，不重试 |

### 为什么这样处理

- **不能让异常直接冒泡**：消费循环若把重复订单当失败，会不断重试同一条消息，形成死循环。
- **必须回滚库存**：唯一索引命中说明订单已存在，此时数据库库存不应该再减一次，因此抛异常触发事务回滚是正确的。
- **索引是兜底而不是主逻辑**：Lua 与 `count()` 仍然是第一道防线，唯一索引只在极端并发/数据异常时生效。

### 验证方式

```sql
-- 1. 确认索引存在
SHOW INDEX FROM tb_voucher_order WHERE Key_name = 'uk_user_voucher';

-- 2. 手工插入重复数据应失败
INSERT INTO tb_voucher_order (id, user_id, voucher_id) VALUES (999999, 1, 1);
INSERT INTO tb_voucher_order (id, user_id, voucher_id) VALUES (999998, 1, 1);  -- 期望：Duplicate entry
```

并发验证：把 `createVoucherOrder` 中的 `count()` 校验临时注释掉，再跑秒杀压测，应当不出现重复订单。

---

## D6：收敛缓存实现，抽出可切换的缓存策略

### 原来的问题

`ShopServiceImpl` 单文件 316 行，缓存相关的 4 套实现交织在一起：

- `queryWithPassThrough`（已注释）
- `queryByIdWithMutex`（在用，但保留着原写法）
- `saveShop2Data` + `queryWithLogicalExpire`（逻辑过期，被注释掉）
- `CacheClient` 工具类（通用实现，调用处全部被注释）

`queryById` 里有 5 处被注释的调用，看不出当前到底走哪条路径；`unLock` 直接 `DELETE`，不校验锁的持有者。

### 改动

新增 `com.hmdp.cache` 包：

| 文件 | 职责 |
|---|---|
| `ShopCacheStrategy` | 策略接口，只有 `Shop get(Long shopId)` 一个方法 |
| `MutexShopCacheStrategy` | 互斥锁重建（默认），空值缓存 + 随机 TTL + 双重检查 |
| `LogicalExpireShopCacheStrategy` | 逻辑过期 + 异步重建 + 空值标记 |
| `RedisMutex` | 可在任意线程释放的 Redis 锁，通过 `unlock.lua` 保证释放的原子性 |

配置切换（`application.yaml`）：

```yaml
hmdp:
  cache:
    strategy: mutex          # mutex | logical
    logical-expire-seconds: 20
```

`ShopServiceImpl` 从 316 行降到约 140 行，只保留业务编排：`queryById` 直接委托给策略，`update` 保持 Cache Aside。

同时移除了已无任何引用的 `com.hmdp.utils.CacheClient`。

### 为什么这样处理

- **保留两套方案而不是删掉一套**：缓存击穿的两种解法各有取舍，保留可切换的实现，才能在面试里讲清「为什么这个场景选 A 不选 B」，而不是只会背一套。
- **用 `RedisMutex` 而不是复用 `SimpleRedisLock`**：后者用 `Thread.currentThread().getId()` 作为持有者标识，而逻辑过期策略是在**线程池里**重建缓存的，加锁和解锁发生在不同线程，必然导致解锁失败。新实现把持有者标识绑定到实例，天然支持跨线程释放。
- **策略实现依赖 `ShopMapper` 而不是 `IShopService`**：避免与 `ShopServiceImpl` 形成循环依赖。

### 验证方式

```bash
# 默认互斥锁
curl http://localhost:8081/shop/1

# 切换逻辑过期后重启，重复请求该接口
# application.yaml -> hmdp.cache.strategy: logical
curl http://localhost:8081/shop/1
```

两种模式下都应满足：

- 首次请求回源数据库，第二次起命中缓存（观察 Redis 中 `cache:shop:{id}`）
- 查询不存在的 id 后，Redis 中出现空串并且 2 分钟左右过期
- 逻辑过期模式下，超过 20 秒后请求仍立即返回，同时后台线程完成刷新

---

## 待办（未在本次改动范围内）

- D1：`VoucherOrderServiceImpl` 中的 `proxy` 仍是实例字段，并发不安全
- D2：`handlePendingList()` 使用 `ReadOffset.from("0")`，读的是全量消息而非 pending list
- D4：已随 D6 一并解决（`RedisMutex` 通过 Lua 校验持有者后删除）
- D5：下单失败后未回补 Redis 库存

---

## D2：修复 PEL 处理逻辑

### 先说一个容易理解错的点

`XREADGROUP` 指定具体 ID（而不是 `>`）时，返回的是**当前消费者自己 PEL 里、ID 大于该值的消息**，
不是整条 Stream。所以原来的 `ReadOffset.from("0")` 读的确实是 c1 的 PEL，方向没错。

它真正的问题在别处（见下），这也是为什么不能只改一行了事。

### 原来的问题

1. **只在异常分支触发**：`catch` 里才调用 `handlePendingList()`。进程被 `kill -9`、
   容器重启、服务器断电时 catch 根本不会执行，消息永远留在 PEL 里。
2. **没有投递次数上限**：处理失败会一直重投，日志和 CPU 被同一条毒消息拖死。
3. **`block(2s)` 串行处理**：一次只取一条，还带 2 秒阻塞，补偿速度跟不上。
4. **失败即 `break`**：一条消息异常就退出整个补偿循环，后面的消息本轮全部放弃。
5. **多实例无法接管**：只能看到自己名下的 PEL，A 实例崩溃后 B 实例捞不到它的消息。

### 改动

| 位置 | 内容 |
|---|---|
| `handlePendingList()` | 改为 `XPENDING` 查投递次数 + `XREADGROUP 0` 重新投递自己的 PEL |
| `handlePendingList()` | 增加 `AtomicBoolean` 防重入，主循环与定时任务不会同时扫描 |
| `handlePendingList()` | 投递次数达到 3 次后放弃并 `XACK`，避免无限重投 |
| `handlePendingList()` | 用 `processingId` 跳过主循环正在处理的那条，避免并发处理同一订单 |
| `init()` | 新增 10 秒一次的定时扫描任务，进程重启后也能自愈 |
| `handleRecord()` | 抽出"反序列化 -> 建单 -> XACK"的公共流程，主循环与重投共用 |
| `consumerName` | 改为配置项 `hmdp.mq.consumer-name`，多实例部署时可区分消费者 |

### 为什么不用 XCLAIM

`XCLAIM` 是官方推荐的补偿方式，但 **`StreamOperations.claim(...)` 从 spring-data-redis 2.7 才有**。
本项目为了使用 `GeoReference` / `GeoSearchCommandArgs`（附近商户）把版本锁在 2.6.2，
升级到 2.7 会连带要求 Spring Framework 5.3，与 Boot 2.3 冲突。

因此采用等价方案：**用同名消费者读自己的 PEL**。

| 场景 | XCLAIM 方案 | 本项目方案 |
|---|---|---|
| 单实例重启后补偿自己的消息 | ✅ | ✅ |
| 处理中不让别的线程抢走 | `minIdleTime` | `processingId` 标记 |
| 多实例互相接管 | ✅ | ❌ 需升级后实现 |

如果后续升级到 2.7+，把第 3 步的 `read(...)` 换成 `claim(...)` 即可，其余逻辑不用动。

### 为什么

- **PEL 是唯一能描述"已投递未确认"的地方**：`XREADGROUP >` 看不到它，只能 `XPENDING`。
- **重投次数必须有上限**：否则一条永远失败的消息会被无限认领。
  RabbitMQ 用死信队列做这件事，Redis Stream 只能自己实现。
- **触发时机不能只挂在 catch 上**：进程被 kill 时 catch 不会执行，只能靠定时扫描。

### 验证方式

```bash
# 1. 造一条会失败的消息（账号 1010 命中调试钩子）
curl -X POST 'http://localhost:8081/voucher-order/seckill/2' -H 'authorization: ...'

# 2. 观察 PEL
redis-cli XPENDING stream.orders g1
redis-cli XPENDING stream.orders g1 - + 10

# 3. 每 30 秒左右应看到 delivery count 增长
# 4. 到 3 次后日志出现「消息重投次数超限，放弃处理」，PEL 被清空
```

验证完记得删除 `createVoucherOrder` 里的调试钩子（搜 `TODO 调试用`）。

---

## D1：修复代理对象并发不安全

### 原来的问题

```java
private IVoucherOrderService proxy;      // 实例字段

public Result seckillVoucher(Long voucherId) {
    ...
    proxy = (IVoucherOrderService) AopContext.currentProxy();   // 请求线程写入
}
```

`proxy` 是共享可变状态，由所有请求线程写、由后台消费线程读。

更严重的问题出现在加了定时扫描之后：**扫描任务可能在没有任何秒杀请求时就开始处理
PEL 里的消息**，此时 `proxy` 还是 `null`，直接 NPE。

而且 `AopContext.currentProxy()` 只在**被代理方法内部**有效，后台线程里根本调不到。

### 改动

```java
@Autowired
@Lazy
private IVoucherOrderService selfProxy;
```

`handleVoucherOrder` 改用 `selfProxy`，`seckillVoucher` 里那行赋值删除。

`@Lazy` 是必须的：不加的话 Spring 启动时发现"自己依赖自己"，会报循环依赖。

### 为什么不是"加个判空"

判空只能避免 NPE，解决不了问题——后台线程拿不到代理对象，事务永远不会生效，
建单会以无事务的方式执行。**根因是取代理的时机不对，不是取值可能为空。**

### 面试点

> 事务是 Spring AOP 实现的，只有通过代理对象调用才会被拦截。
> `AopContext.currentProxy()` 依赖当前线程的代理上下文，
> 在异步线程里调用会失效，所以改为 `@Lazy` 自注入，拿一个始终可用的代理。
