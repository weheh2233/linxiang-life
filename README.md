# 邻享生活（高并发改造版）

邻享生活 —— 基于黑马点评教学项目二次开发的本地生活服务平台，围绕**优惠券秒杀**场景做了高并发与可靠性改造：
Lua 原子预扣 + Redis outbox + RabbitMQ 异步批量建单 + 多级失败补偿，在 1000 并发下做到
**零超卖、零重复下单、Redis 与 MySQL 库存最终一致**。

> 原版是教学项目（Spring Boot + Redis）。本仓库在保留原有业务链路的前提下，
> 重做了秒杀链路、缓存策略和消息可靠性，并补充了压测与文档。

---

## 技术栈

| 分类 | 技术 |
|---|---|
| 语言 / 框架 | Java 8（JDK 11 运行）、Spring Boot 2.3 |
| 持久层 | MyBatis-Plus 3.4、MySQL 8 |
| 缓存 / 并发 | Redis 7、Lettuce、Lua 脚本、Redisson（仅 relay 多实例互斥） |
| 消息队列 | RabbitMQ 3.13（publisher confirm、returns、死信队列、outbox + relay） |
| 部署 | Docker Compose |

---

## 整体架构
![img.png](img.png)
```mermaid
flowchart LR
    U[客户端] -->|HTTP| W[Spring Boot 应用]
    W -->|1. Lua 原子校验+预扣<br/>写 pending 意图| R[(Redis)]
    W -->|2. 发送消息| MQ[[RabbitMQ]]
    MQ -->|3. 入本地缓冲| C[订单消费者<br/>攒批 50 条]
    C -->|4. 按券分组批量建单| DB[(MySQL)]
    C -->|5. 提交后销账| R
    R -->|6. relay 扫描超时意图重投| MQ
    MQ -.->|listener 异常重试耗尽| DLQ[[死信队列]]
    DLQ -->|查单后回补或销账| R
    W -->|读取| CACHE[(Redis 缓存)]
    CACHE -.->|穿透/击穿/雪崩防护| DB
```

> 可交互的全链路图（含 4 个定时任务、3 个 Lua 脚本和全部失败分支）：
> [docs/seckill-full-flow.html](docs/seckill-full-flow.html)，下载后用浏览器打开。

整条链路的正确性建立在两个前提上：

1. **扣减和「发送意图」在同一个 Lua 脚本里完成**，所以预扣成功必然能找回这条消息；
2. **销账只在订单落库之后执行**，所以 pending 里的每条意图都代表「还没最终完成」。

---

## 秒杀链路设计

### 请求阶段（同步）

```
请求 → Lua 脚本（Redis 内原子执行）
        ├─ 时间窗口校验（seckill:begin / seckill:end）
        ├─ 一人一单校验（SISMEMBER seckill:order:{id}）
        ├─ 库存校验（seckill:stock:{id}）
        ├─ 扣减库存 + 记录下单用户
        ├─ ZADD seckill:pending（记录发送意图，score 为下单时间）
        └─ 返回状态码
     → 校验通过则发送 RabbitMQ 消息，立即返回 orderId
```

秒杀接口**不访问数据库**，压测中 P50 稳定在 5~11ms。

| 返回码 | 含义 |
|---|---|
| 0 | 成功 |
| 1 | 库存不足 |
| 2 | 重复下单 |
| 3 | 未预热 |
| 4 | 活动未开始 |
| 5 | 活动已结束 |

### 消费阶段（异步）

```
RabbitMQ → SeckillOrderConsumer
            └─ 本地缓冲（入队后立即 ack，丢失由 pending + relay 兜底）
                └─ 定时攒批（最多 50 条）
                      └─ 按 voucherId 分组（一批可能混多张券）
                            ├─ 组内按 userId 去重
                            ├─ 查询已存在订单做预检
                            ├─ 一条 UPDATE 扣整组库存（stock >= k）
                            ├─ saveBatch 批量插入
                            └─ 事务提交后销账（ZREM pending）
```

三个关键点：

- **为什么攒批**：每单一次事务要付两次 fsync + 一次行锁；50 单合并后只付一次。
- **为什么按券分组**：队列和本地缓冲是所有券共享的，一批 50 条里可能混着多张券。
  不分组就会出现「扣了 A 券的库存、插入了 B 券的订单」，直接超卖。
- **为什么提交后才销账**：如果先销账再提交、事务又回滚，pending 没了、订单也没了，
  relay 也不会再重投，就是彻底丢单。

---

## 可靠性：每个失败点都有兜底

| 失败点 | 捕获方式 | 处理 |
|---|---|---|
| 消息发送异常（连接断开 / 序列化失败） | `try/catch` | 同步回补 Redis 预扣并销账，返回"系统繁忙" |
| 消息未到达交换机 | `ConfirmCallback`（ack=false） | 从 CorrelationData 取 orderId/voucherId/userId，异步回补并销账 |
| 消息到交换机但路由不到队列 | `ReturnCallback` | 反序列化消息体，异步回补并销账 |
| 预扣成功但进程崩溃 / 消息丢失 | Redis outbox（`seckill:pending`） | relay 扫描超时意图重新投递，直到建单或放弃 |
| 批量落库失败 | 消费者 `catch`（消息已 ack） | pending 保留，由 relay 重投 |
| 批量扣库存失败（Redis 多算） | `stock >= k` 不满足 | 以 DB 库存为准纠偏 Redis，退还用户资格并销账 |
| relay 重投超限 | 300s 放弃窗口 | `abandonPending`：查库，有单只销账，无单回补库存 |
| listener 层异常（如反序列化失败） | 本地重试 3 次（1s/2s/4s） | 耗尽后 reject → 死信队列 → `abandonPending` |
| 回补 / 纠偏本身失败 | `SeckillReconcileTask` | 连续两次不一致才告警，人工介入 |

几个容易踩的坑，都已处理：

1. **路由失败不会进死信队列**——没有队列接收，死信机制压根不触发，消息被静默丢弃。
   必须配置 `spring.rabbitmq.template.mandatory: true`，靠 `publisher-returns` + ReturnCallback 才能发现。
2. **死信消费者必须吞掉所有异常**——否则消息会再次 reject 回到死信队列，形成二阶死循环。
3. **批量落库的异常不会走 Spring AMQP 的重试 / 死信**——消息在入缓冲时就已 ack，
   真正的兜底是 Redis outbox + relay。
4. **Lua 脚本不是事务**——`redis.call` 报错时，之前执行的写命令不会回滚。
   所以脚本必须「先扣库存、再写 pending 意图」：失败时最多少卖，绝不会多出一条没有预扣的订单（超卖）。
5. **回补本身也可能失败**（比如回补时 Redis 不可用），所以还需要事后核对：
   `SeckillReconcileTask` 定时比对「Redis 库存 / 已下单集合」与「MySQL 库存 / 订单数」，
   连续两次不一致才告警（过滤在途消息造成的短暂偏差），只检测不自动修正。

### 幂等的四层防护

```
Lua SISMEMBER（Redis）
  → 组内 userId 去重（同一批内的重复消息）
    → existed 预检（MySQL 读）
      → 唯一索引 uk_user_voucher（MySQL 写，最终兜底）
```

前三层降低重复概率，**只有数据库唯一约束能真正兜底**；并发撞唯一索引时整批事务回滚，
pending 意图保留，由 relay 重投后收敛，不会出现"库存扣了但订单没建"。

---

## 缓存设计

商户查询实现了可切换的两种策略（`hmdp.cache.strategy`）：

| 策略 | 实现 | 适用场景 |
|---|---|---|
| `mutex` | 互斥锁重建，只有一个线程回源 | 强一致（价格、库存） |
| `logical` | 逻辑过期 + 异步重建，过期瞬间返回旧值 | 弱一致（商户详情） |

两种实现都内置了**穿透**（空值缓存）、**雪崩**（随机 TTL）、**击穿**（互斥/逻辑过期）的防护。

秒杀缓存采用「启动预热 + 新建券即时预热」共用同一套组件（`SeckillCacheWarmer`），
库存写入用 `SETNX`，避免重启时把已售出的库存重置。

---

## 压测结果

> 环境：AMD Ryzen 7 8745H（8C16T）/ 16GB / 应用与压测客户端同机。
> 单机压测数字偏保守，同环境横向对比有效。测试日期 2026-11-14，对应 v2 架构。

| 场景 | 并发 | 初始库存 | 错误 | P50 | P95 | P99 | 成交订单 | 一致性 |
|---|---|---|---|---|---|---|---|---|
| 基准 | 200 | 3000 | 0 | 7ms | 78ms | 79ms | 200 | ✅ |
| 常规 | 500 | 3000 | 0 | 7ms | 121ms | 154ms | 500 | ✅ |
| 高并发 | 1000 | 3000 | 0 | 11ms | 349ms | 509ms | 1000 | ✅ |
| **超卖验证** | **500** | **300** | **0** | 6ms | 189ms | 196ms | **300** | ✅ |
| 一人一单 | 50（同 token） | 100 | 0 | 5ms | 60ms | 60ms | **1** | ✅ |
| 极限抢购 | 1000 | 1 | 0 | 6ms | 349ms | 353ms | **1** | ✅ |

**500 人抢 300 张券，恰好成交 300 单，数据库库存归零，无重复下单。**

### 与 v1 对比

| 场景 | v1 P50 / P95 / P99 | v2 P50 / P95 / P99 |
|---|---|---|
| 200 并发 | 113 / 326 / 329 ms | 7 / 78 / 79 ms |
| 500 并发 | 10 / 226 / 234 ms | 7 / 121 / 154 ms |
| 1000 并发 | 16 / 385 / 422 ms | 11 / 349 / 509 ms |
| 500 抢 300 | 8 / 347 / 366 ms | 6 / 189 / 196 ms |

中低并发改善明显；1000 并发 P99 略高于 v1，属于单机环境下 JMeter 与应用争抢 CPU 的波动。

### 压测暴露的三层瓶颈

| 层次 | 现象 | 原因 | 处理 |
|---|---|---|---|
| 连接层 | 500 并发 27% 连接被拒 | Tomcat 默认 `max-threads=200`、`accept-count=100` | 调至 800 / 2000 |
| 缓存层 | P50 从 14ms 恶化到 359ms | Redis 连接池 `max-active=10`，请求排队 | 调至 50 |
| 消费层 | 队列积压持续增长 | `@RabbitListener` 默认仅 1 个消费线程 | `concurrency=10` |

还有一处**压测方法本身的陷阱**：500 并发在 40ms 内建立连接会打爆 Windows 的 listen backlog（上限 200），
表现为 `Connection refused`，与服务端能力无关；ramp 调到 5 秒后错误归零。

详细报告见 [PERF.md](PERF.md)。

---

## 架构演进

| 版本 | 秒杀请求 | 异步建单 | 一致性保障 |
|---|---|---|---|
| v1 | Lua 预扣 → RabbitMQ 单条消息 | Redisson 用户锁 + 每单一个事务 | 同步回补 + confirm/return + DLX + 对账 |
| v2 | Lua 预扣 + **Redis outbox** | **本地攒批 50 条 + 按券分组批量落库** | outbox/relay + 纠偏 + DLX + 对账 |

三处变化的理由：

1. **去掉分布式锁**：锁在热点路径上是瓶颈——每单一次 `tryLock` / `unlock` 的 Redis 往返加锁竞争，
   QPS 越高越亏。一人一单的最终防线本来就是 DB 唯一索引，锁只是减少冲突，不是正确性来源。
2. **单条事务改批量**：每单两次 fsync、一次行锁，攒批 50 条后只付一次。
3. **内存里的 correlationData 换成 Redis outbox**：v1 的确认回调只活在进程内存里，
   进程一崩就再也无法回补；v2 把「发送意图」和扣减写进同一个 Lua，宕机重启后 relay 自动续投。

---

## 设计取舍与已知边界

- **异步下单的结果确定性**：秒杀接口返回 `orderId` 只代表「预扣成功、已受理」，不代表订单已落库。
  目前没有订单状态查询接口，前端无法区分「处理中」和「最终失败」。后续应加一个按 orderId 查询的接口，
  状态直接来自「DB 订单 / pending / 都没有」。
- **库存热点未分桶**：单券仍是单 Redis key + 单 DB 行。库存到 10 万级、单 key 成为瓶颈时才需要分桶，
  当前规模做分桶会引入「木桶效应」和借还逻辑，属于过度设计。
- **对账只告警不修复**：避免自动改 Redis 掩盖真实缺陷，差异留给人工确认。
- **Redis 持久化是前提**：outbox 和库存同存 Redis，未开持久化时宕机会一起丢；二者状态自洽，但会少卖。
- **没有自动化测试**：目前靠 JMeter 场景脚本验证不变量，后续补并发不超卖、分组、幂等三类集成测试。

---

## 快速开始

### 方式一：容器一键启动（推荐）

```bash
docker compose up -d --build
docker compose logs -f app
```

会启动 **MySQL + Redis + RabbitMQ + 应用** 四个容器：

| 服务 | 宿主端口 | 说明 |
|---|---|---|
| MySQL | 3307 | 容器内 3306，避开本机已装的 MySQL；首次启动自动执行 `db/hmdp.sql` |
| Redis | 6379 | 密码 123456 |
| RabbitMQ | 5672 / 15672 | 管理台 guest/guest |
| 应用 | 8081 | 多阶段构建（Maven 编译 + JRE 运行） |

> 首次启动 MySQL 需要初始化数据目录并导入建表脚本，Windows 上约 3~5 分钟，
> `app` 容器会等待 `mysql` 健康检查通过后再启动。
>
> 建表脚本来自 MySQL 5.6 时代，含 `DEFAULT '0000-00-00 00:00:00'`，
> 因此容器启动参数里放宽了 `sql_mode`，否则 MySQL 8 会报 `Invalid default value`。

### 方式二：本地开发

1. 只启动依赖：

```bash
docker compose up -d mysql redis rabbitmq
```

2. 在 IDEA 里运行 `HmDianPingApplication`（连接 `127.0.0.1`），或：

```bash
mvn spring-boot:run
```

3. 启动时会自动预热未结束的秒杀券到 Redis：

```
秒杀库存预热开始，待处理 N 张券
预热完成: voucherId=19, 已下单用户=0, 库存=3000, 是否新建=true, ...
```

### 关键配置（`application.yaml`）

```yaml
spring:
  rabbitmq:
    publisher-confirm-type: correlated
    publisher-returns: true
    template:
      mandatory: true        # 路由失败才会真正退回，缺这行 ReturnCallback 永远不触发
    listener:
      simple:
        concurrency: 10
        max-concurrency: 20
hmdp:
  seckill:
    relay-interval-ms: 2000        # pending 重投扫描间隔
    reconcile-interval-ms: 300000  # 对账间隔
  cache:
    strategy: mutex
```

### 压测

```powershell
cd loadtest

# 常规场景
powershell -ExecutionPolicy Bypass -File run.ps1 -Threads 1000 -Ramp 5

# 超卖验证：库存 300，500 人抢
powershell -ExecutionPolicy Bypass -File run.ps1 -Threads 500 -Ramp 5 -Stock 300

# 一人一单：同一 token 50 并发
powershell -ExecutionPolicy Bypass -File run.ps1 -Threads 50 -Ramp 5 -Stock 100 -Csv tokens-one.csv -Tag same-user
```

脚本会自动重置数据与活动时间、执行压测、等待队列消费并做一致性校验。

---

## 目录结构

```
src/main/java/com/hmdp
├── cache/          缓存策略（互斥锁 / 逻辑过期）
├── mq/             订单消费者（攒批）、死信消费者、生产端确认回调
├── task/           启动预热、缓存写入、pending relay、库存对账、缓存清理
├── event/          消息体定义
├── controller/     HTTP 接口
├── service/        业务逻辑
└── utils/          常量、ID 生成器

src/main/resources
├── seckill.lua        秒杀原子脚本（预扣 + 写 pending 意图）
├── rollback.lua       失败回补（SREM 返回值做幂等，同时销账）
├── stock-correct.lua  Redis 与 DB 不一致时以 DB 为准纠偏
└── db/hmdp.sql        建表脚本（含唯一索引 uk_user_voucher）

loadtest/           JMeter 压测计划、token CSV、一键脚本
```

---

## 改造记录

- [FIXES.md](FIXES.md) —— 每个缺陷的「问题 / 根因 / 改法 / 验证方式」
- [PERF.md](PERF.md) —— 完整压测报告

---

## 后续计划

- [ ] 订单状态查询接口（区分处理中 / 成功 / 已失败）
- [ ] 监控告警（对账差异、pending 积压、死信队列长度）
- [ ] 自动化测试（并发不超卖、批量分组、重复消息幂等）
- [ ] 库存分桶（仅在单券库存到 10 万级时评估）
