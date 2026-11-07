# 黑马点评（高并发改造版）

基于黑马点评业务的本地生活服务平台，围绕**优惠券秒杀**场景做了高并发与可靠性改造：
Redis 预扣 + RabbitMQ 异步下单 + 死信兜底 + 数据库幂等，最终在 1000 并发下做到
**零超卖、零重复下单、Redis 与 MySQL 库存最终一致**。

> 原版是教学项目（Spring Boot + Redis）。本仓库在保留原有业务链路的前提下，
> 重做了秒杀链路、缓存策略和消息可靠性，并补充了压测与文档。

---

## 技术栈

| 分类 | 技术 |
|---|---|
| 语言 / 框架 | Java 8、Spring Boot 2.3 |
| 持久层 | MyBatis-Plus 3.4、MySQL 8 |
| 缓存 / 并发 | Redis 7、Lettuce、Redisson、Lua 脚本 |
| 消息队列 | RabbitMQ 3.13（publisher confirm、死信队列、手动重试策略） |
| 部署 | Docker Compose |

---

## 整体架构

```mermaid
flowchart LR
    U[客户端] -->|HTTP| W[Spring Boot 应用]
    W -->|1. Lua 原子校验+预扣| R[(Redis)]
    W -->|2. 发送消息| MQ[[RabbitMQ]]
    MQ -->|3. 异步消费| C[订单消费者]
    C -->|4. 幂等建单| DB[(MySQL)]
    MQ -.->|重试耗尽| DLQ[[死信队列]]
    DLQ -->|回补库存| R
    W -->|读取| CACHE[(Redis 缓存)]
    CACHE -.->|穿透/击穿/雪崩防护| DB
```

---

## 秒杀链路设计

### 请求阶段（同步）

```
请求 → Lua 脚本（Redis 内原子执行）
        ├─ 时间窗口校验（seckill:begin / seckill:end）
        ├─ 一人一单校验（SISMEMBER seckill:order:{id}）
        ├─ 库存校验（seckill:stock:{id}）
        ├─ 扣减库存 + 记录下单用户
        └─ 返回状态码
     → 校验通过则发送 RabbitMQ 消息，立即返回 orderId
```

秒杀接口**不访问数据库**，所以 P50 稳定在 10ms 量级。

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
            └─ Redisson 分布式锁（按 userId）
                └─ 事务：count 校验 → 扣 MySQL 库存 → 建单
                      └─ 唯一索引 uk_user_voucher 兜底
```

---

## 可靠性：四种失败路径都有兜底

| 失败点 | 捕获方式 | 处理 |
|---|---|---|
| 消息发送异常（连接断开） | `try/catch` | 同步回补 Redis 预扣，返回"系统繁忙" |
| 消息未到达交换机 | `ConfirmCallback`（ack=false） | 从 CorrelationData 取业务字段，异步回补 |
| 消息到交换机但路由不到队列 | `ReturnCallback` | 反序列化消息体，异步回补 |
| 消费失败 | 本地重试 3 次（1s/2s/4s） | 耗尽后 reject → 死信队列 → 回补 |

两个容易踩的坑，都已处理：

1. **路由失败不会进死信队列**——没有队列接收，死信机制压根不触发，消息被静默丢弃。
   必须靠 `publisher-returns` + ReturnCallback 才能发现。
2. **死信消费者必须吞掉所有异常**——否则消息会再次 reject 回到死信队列，形成二阶死循环。
3. **回补本身也可能失败**（比如回补时 Redis 不可用），所以还需要事后核对：
   `SeckillReconcileTask` 定时比对「Redis 库存 / 已下单集合」与「MySQL 库存 / 订单数」，
   连续两次不一致才告警（过滤在途消息造成的短暂偏差），只检测不自动修正。

### 幂等的三层防护

```
Lua SADD（Redis）→ count 校验（MySQL 读）→ 唯一索引 uk_user_voucher（MySQL 写）
```

前两层降低重复概率，**只有数据库唯一约束能真正兜底**；命中唯一索引时抛业务异常触发事务回滚，
避免"库存扣了但订单没建"。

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

> 环境：AMD Ryzen 7 8745H（8C16T）/ 16GB / 单机（客户端与服务端同机）。
> 单机压测数字偏保守，同环境横向对比有效。

| 场景 | 并发 | 初始库存 | 错误 | P50 | P95 | P99 | 成交订单 | 一致性 |
|---|---|---|---|---|---|---|---|---|
| 基准 | 200 | 3000 | 0 | 113ms | 326ms | 329ms | 200 | ✅ |
| 常规 | 500 | 3000 | 0 | 10ms | 226ms | 234ms | 500 | ✅ |
| 高并发 | 1000 | 3000 | 0 | 16ms | 385ms | 422ms | 1000 | ✅ |
| **超卖验证** | **500** | **300** | **0** | 8ms | 347ms | 366ms | **300** | ✅ |

**500 人抢 300 张券，恰好成交 300 单，数据库库存归零，无重复下单。**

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

```bash
docker compose up -d mysql redis rabbitmq   # 只起依赖
```

然后在 IDEA 里运行 `HmDianPingApplication`（连接 `127.0.0.1`）。

### 关键配置（`application.yaml`）

```yaml
spring:
  datasource:
    url: jdbc:mysql://localhost:3306/hmdp?...
  redis:
    host: 127.0.0.1
    password: "123456"
    database: 11
  rabbitmq:
    host: 127.0.0.1
    username: guest
    password: guest
hmdp:
  cache:
    strategy: mutex
```

### 3. 启动

```bash
mvn spring-boot:run
# 或直接运行 HmDianPingApplication
```

启动时会自动预热未结束的秒杀券到 Redis，日志可见：

```
秒杀库存预热开始，待处理 N 张券
预热完成: voucherId=19, 已下单用户=0, 库存=3000, 是否新建=true, ...
```

### 4. 压测

```powershell
cd loadtest
powershell -ExecutionPolicy Bypass -File run.ps1 -Threads 1000 -Ramp 5
powershell -ExecutionPolicy Bypass -File run.ps1 -Threads 500 -Ramp 5 -Stock 300   # 超卖验证
```

---

## 目录结构

```
src/main/java/com/hmdp
├── cache/          缓存策略（互斥锁 / 逻辑过期 / 可跨线程释放的 Redis 锁）
├── mq/             秒杀消息消费者、死信消费者、生产端确认回调
├── task/           启动预热、缓存写入组件
├── event/          消息体定义
├── exception/      业务异常
├── controller/     HTTP 接口
├── service/        业务逻辑
└── utils/          常量、分布式锁、ID 生成器等

src/main/resources
├── seckill.lua     秒杀原子脚本
├── rollback.lua    失败回补脚本（SREM 返回值做幂等）
└── db/migration/   增量 SQL

loadtest/           JMeter 压测计划、用户 token、一键脚本
```

---

## 改造记录

- [FIXES.md](FIXES.md) —— 每个缺陷的「问题 / 根因 / 改法 / 验证方式」
- [PERF.md](PERF.md) —— 完整压测报告

---

## 后续计划

- [ ] Elasticsearch 商户搜索（索引 + 全量导入 + MQ 增量同步）
- [ ] 项目容器化（Dockerfile，应用与 Redis/RabbitMQ 同网络）
- [ ] 接口文档（Knife4j）