# 改造记录

记录对原版黑马点评项目做的针对性改动。每一条都说明「原来的问题」「怎么改」「为什么」「怎么验证」。

当前对应 **v2 架构**：Lua 原子预扣 + Redis outbox + RabbitMQ 异步批量建单 + 多级补偿。
v1（Redisson 用户锁 + 单条消费 + Redis Stream 方案）的历史内容已移除，避免与当前实现混淆。

---

## 1. 为订单表补充一人一单唯一约束

### 原来的问题

`tb_voucher_order` 只有主键索引。一人一单完全依赖两处应用层校验：

1. `seckill.lua` 中的 `SISMEMBER` + `SADD`
2. 建单前的 `count()` / `existed` 查询

这两处**都不是原子的**：Lua 校验与数据库写入之间隔着消息队列；预检与写入之间也存在窗口。
Redis 数据丢失、消息重投、多实例并发消费时，数据库仍可能产生重复订单。

### 改动

| 文件 | 内容 |
|---|---|
| `src/main/resources/db/hmdp.sql` | 建表语句增加 `UNIQUE INDEX uk_user_voucher(user_id, voucher_id)` |
| `src/main/resources/db/migration/V2__uk_user_voucher.sql` | 已建库的增量脚本，含执行前的重复数据检查 |
| `VoucherOrderServiceImpl#createOrdersForVoucher` | 批量插入命中唯一索引 → 整批事务回滚，pending 保留，由 relay 重投后收敛 |

### 为什么这样处理

- **索引是最终防线，不是主逻辑**：Lua、批内去重、`existed` 预检都在降低重复概率，
  只有数据库唯一约束能真正保证「一人一单」。
- **不能把重复订单当消费失败无限重试**：v2 中批量落库异常被消费者吞掉，消息已 ack；
  真正的补偿是 relay 重投，重投后会先被 `existed` 预检过滤，不会形成死循环。
- **整批回滚是可接受的代价**：并发撞索引说明另一条路径已经建单，回滚本批不会丢数据，
  pending 还在，重投后销账即可。

### 验证方式

```sql
-- 1. 确认索引存在
SHOW INDEX FROM tb_voucher_order WHERE Key_name = 'uk_user_voucher';

-- 2. 手工插入重复数据应失败
INSERT INTO tb_voucher_order (id, user_id, voucher_id) VALUES (999999, 1, 1);
INSERT INTO tb_voucher_order (id, user_id, voucher_id) VALUES (999998, 1, 1);  -- 期望：Duplicate entry
```

并发验证：同一 token 50 并发只成交 1 单；500 抢 300 恰好成交 300 单。见 [PERF.md](PERF.md) 第六节。

---

## 2. 秒杀链路无锁化：去掉 Redisson 用户锁

### 原来的问题

v1 在消费端按 `userId` 加 Redisson 分布式锁，每单一次 `tryLock` / `unlock`。

- 锁只减少冲突，**不提供正确性保证**：真正兜底的是数据库唯一索引。
- 热点路径上每单多两次 Redis 往返，QPS 越高越亏；锁竞争还会放大尾延迟。

### 改动

- 删除 `handleVoucherOrder` 里的用户级 Redisson 锁。
- 一人一单改由四层保证：Lua `SISMEMBER` → 批内 `userId` 去重 → `existed` 预检 → `uk_user_voucher`。
- Redisson 仅保留在 `SeckillPendingRelay` 中，用于多实例之间互斥执行 relay，不进入下单主链路。

### 为什么

分布式锁是热点路径上的反模式：它把并发变串行，还引入额外的网络往返和锁超时问题。
秒杀的正确性应该来自「原子操作 + 唯一约束 + 幂等补偿」，而不是锁。

### 验证方式

- 同 token 50 并发：只成交 1 单，库存只减 1。
- 1000 并发：0 重复用户，DB/Redis 库存一致。

---

## 3. 单条消费改为本地攒批 + 按券分组批量落库

### 原来的问题

v1 每条消息一次事务：两次 fsync + 一次行锁，单量越大成本越高。

同时，MQ 队列和消费端本地缓冲是**所有券共享**的，一批消息里可能混着多张券。
如果直接取 `messages.get(0).getVoucherId()`，会出现「扣了 A 券库存、插入了 B 券订单」，直接超卖。

### 改动

| 位置 | 内容 |
|---|---|
| `SeckillOrderConsumer` | listener 只把消息放入本地缓冲并立即 ack；定时 `flush` 取最多 50 条 |
| `VoucherOrderServiceImpl#createOrdersFromMessages` | 按 `voucherId` 分组，逐组处理 |
| `createOrdersForVoucher` | 组内按 `userId` 去重 → `existed` 预检 → 一条 `UPDATE stock = stock - k`（`stock >= k`）→ `saveBatch` |
| 销账 | 成功组在 `afterCommit` 销账；扣库存失败组纠偏后只销自己这一组 |

### 为什么

- **批量摊销固定成本**：50 单合并后只付一次行锁和一次 fsync。
- **按券分组是正确性要求**：不同券的库存是不同行，必须各扣各的。
- **按组销账是故障隔离要求**：A 组成功、B 组异常回滚时，不能把 B 组的 pending 也删掉，
  否则 B 组订单永远不会被重投，直接丢单。
- **消息先 ack 不怕丢**：即使进程在落库前崩溃、缓冲里的消息丢失，Redis 里的 pending 还在，
  relay 会重新投递。

### 验证方式

- 压测 200 / 500 / 1000 并发全部 0 错误，订单数与库存扣减严格对应。
- 建议构造一批同时包含两张券的消息，断言两张券的库存各自扣减（自动化测试待补）。

> 注意：批量落库的异常在消费者内部被捕获，消息已 ack，**不会走 Spring AMQP 的重试和死信**。
> 这一层的真正兜底是 Redis outbox + relay，配置文件里的 `retry` / `default-requeue-rejected`
> 只对 listener 层异常（如反序列化失败）生效。

---

## 4. Redis outbox + relay：补上「预扣成功但消息没发出」的窗口

### 原来的问题

Lua 预扣在 Redis，发送消息在 RabbitMQ，两者跨系统，无法原子完成。

只要 Lua 成功、消息没发出去（网络超时、进程崩溃、进程被 kill），就会出现：

- 库存已经扣了，但没有对应消息；
- 该用户已在 `seckill:order` 集合里，重试会返回「不能重复下单」；
- 这一笔库存永久少卖，只能靠人工发现。

v1 的 `CorrelationData` 只活在进程内存里，进程一死，确认回调也不会发生。

### 改动

| 位置 | 内容 |
|---|---|
| `seckill.lua` | 扣减库存、记录用户之后，追加 `ZADD seckill:pending <now> <orderId:voucherId:userId>` |
| `SeckillOrderConsumer` / `createOrdersForVoucher` | 订单落库并提交后 `ZREM` 销账；幂等命中时也销账 |
| `SeckillPendingRelay` | 每 2 秒扫描停留超过 60 秒的意图并重投；Redisson 锁保证多实例只有一个 relay 在跑 |
| 重投策略 | 前 5 次快速重投，之后每 30 秒退避重投；超过 300 秒调用 `abandonPending` |
| `abandonPending` | 先查订单：存在只销账，不存在才回补库存 |
| `SeckillDeadLetterConsumer` | listener 层异常重试耗尽进入死信后，同样走 `abandonPending` |

### 为什么

- **扣减和意图必须在同一个 Lua 里**：这是 outbox 能工作的前提。Java 侧「先扣再记录」中间仍有宕机窗口。
- **顺序必须是先扣减、后写意图**：Redis Lua 不是事务，`redis.call` 报错时前面的写命令不会回滚。
  先扣后写，最坏情况是少卖；反过来会多出一条没有预扣的订单，即超卖。
- **销账只能在提交后**：事务回滚时 pending 必须保留，否则 relay 不会再投。
- **至少一次投递**：重投会产生重复消息，靠四层幂等收敛。

### 验证方式

- 压测结束后 `seckill:pending` 应为空。
- 手工往 `seckill:pending` 插入一条过期意图，观察 relay 重投、订单落库、意图被删除。
- 秒杀中途 `docker restart hmdp-app`，重启后 pending 中的意图应被 relay 补投。

---

## 5. 扣库存失败时以 DB 为准纠偏，而不是回补

### 原来的问题

如果 Redis 库存比 DB 库存多（预热后直接改库、后台调库存、历史偏差），
DB 的 `stock >= k` 会失败。此时如果「回补 +1」，Redis 会越补越多，偏差永远收敛不了。

### 改动

| 位置 | 内容 |
|---|---|
| `SeckillVoucherMapper#selectStockForUpdate` | `SELECT stock ... FOR UPDATE`，当前读，绕过事务快照 |
| `stock-correct.lua` | `SET` Redis 库存为 DB 当前值；`SREM` 用户资格；`ZREM` 意图；`HDEL` 重投计数 |
| `VoucherOrderServiceImpl#correctStock` | 每组只读一次 DB 库存，纠正后销账本组 |

### 为什么

- **纠偏是收敛的**：以 DB 真值覆盖 Redis，下一次 Lua 校验就恢复正常。
- **回补是发散的**：Redis 已经多算，再 +1 只会让更多请求被错误放行。
- **`FOR UPDATE` 是必要的**：普通 `SELECT` 在 REPEATABLE READ 下读事务快照，可能拿到偏高的旧值。

### 验证方式

手工把 `seckill:stock:19` 调高到比 DB 多，触发一批下单，确认日志出现「已按 DB 库存纠偏」，
且最终 Redis 库存等于 DB 库存。

---

## 6. 生产端确认与退回：区分四种投递失败

### 原来的问题

只靠 `convertAndSend` 的 `try/catch` 抓不到两类失败：

1. 消息到达 broker 但被拒绝（`ack=false`）；
2. 消息到了交换机但路由不到任何队列——这类消息**不会进死信队列**，会被静默丢弃。

### 改动

配置：

```yaml
spring:
  rabbitmq:
    publisher-confirm-type: correlated
    publisher-returns: true
    template:
      mandatory: true     # 缺这行，路由失败时 broker 直接丢弃，ReturnCallback 永远不触发
```

| 回调 | 处理 |
|---|---|
| `ConfirmCallback`（ack=false） | 从 `SeckillCorrelationData` 取 orderId/voucherId/userId，回补并销账 |
| `ReturnCallback` | 反序列化消息体，回补并销账 |
| 同步异常 | `seckillVoucher` 的 `try/catch` 立即回补 |
| 消费侧失败 | listener 异常走重试 → DLX；批量落库异常走 outbox + relay |

### 为什么

- `publisher-returns: true` 只让连接工厂接收退回消息，**消息本身还必须带 `mandatory` 标志**，
  broker 才会在路由失败时退回。
- 四种失败路径覆盖的层级不同，不能互相替代。

### 验证方式

- 临时把 routingKey 改成不存在的值，触发 `ReturnCallback`，确认库存被回补。
- 停掉 RabbitMQ 后发起秒杀，确认同步异常路径回补。

---

## 7. 收敛缓存实现，抽出可切换的缓存策略

### 原来的问题

`ShopServiceImpl` 单文件 300+ 行，缓存相关的多套实现交织在一起：
`queryWithPassThrough`、`queryByIdWithMutex`、`saveShop2Data` + `queryWithLogicalExpire`、
`CacheClient` 工具类等，大量调用被注释，看不出当前走哪条路径；
`unLock` 直接 `DELETE`，不校验锁的持有者。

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

`ShopServiceImpl` 只保留业务编排：`queryById` 委托给策略，`update` 保持 Cache Aside。
已无引用的 `com.hmdp.utils.CacheClient` 被移除。

### 为什么

- **保留两套方案而不是删掉一套**：缓存击穿的两种解法各有取舍，保留可切换实现，
  才能在面试里讲清「为什么这个场景选 A 不选 B」。
- **用 `RedisMutex` 而不是复用 `SimpleRedisLock`**：后者用 `Thread.currentThread().getId()`
  作为持有者标识，而逻辑过期策略是在**线程池里**重建缓存的，加锁和解锁发生在不同线程，
  必然导致解锁失败。新实现把持有者标识绑定到实例，天然支持跨线程释放。
- **策略实现依赖 `ShopMapper` 而不是 `IShopService`**：避免与 `ShopServiceImpl` 形成循环依赖。

### 验证方式

```bash
# 默认互斥锁
curl http://localhost:8081/shop/1

# 切换逻辑过期后重启，重复请求该接口
curl http://localhost:8081/shop/1
```

两种模式下都应满足：

- 首次请求回源数据库，第二次起命中缓存（观察 Redis 中 `cache:shop:{id}`）
- 查询不存在的 id 后，Redis 中出现空串并在 2 分钟左右过期
- 逻辑过期模式下，超过 20 秒后请求仍立即返回，同时后台线程完成刷新

---

## 已知边界

- **异步下单的结果确定性**：秒杀接口返回 `orderId` 只代表「预扣成功、已受理」，
  目前没有订单状态查询接口，前端无法区分「处理中」和「最终失败」。
- **对账只告警不修复**：`SeckillReconcileTask` 连续两次不一致才告警，避免自动修改掩盖真实缺陷。
- **库存未分桶**：单券仍是单 Redis key + 单 DB 行，库存到 10 万级才需要分桶。
- **Redis 持久化是前提**：outbox 和库存同存 Redis，未持久化时宕机会一起丢（状态自洽，但少卖）。
- **没有自动化测试**：目前靠 JMeter 场景脚本验证不变量，后续补集成测试。

---

## 验证汇总

- 压测数据与瓶颈分析：[PERF.md](PERF.md)
- 核心不变量：不超卖、一人一单、Redis/DB 库存最终一致、pending 最终清空
- 复现：`cd loadtest && powershell -ExecutionPolicy Bypass -File run.ps1 -Threads 500 -Ramp 5 -Stock 300`
