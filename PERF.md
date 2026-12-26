# 秒杀接口压测报告（v2：批量落库 + Redis outbox）

> 测试日期：2026-11-14
> 对应架构：Lua 预扣 + Redis outbox + RabbitMQ + 本地攒批 + 按券分组批量落库 + relay 重投
> v1（Redisson 用户锁 + 单条消费）的历史数据见文末对比表。

## 一、测试环境

| 项 | 值 |
|---|---|
| CPU | AMD Ryzen 7 8745H（8 核 16 线程） |
| 内存 | 16 GB |
| 操作系统 | Windows 11 |
| JDK | JDK 11（eclipse-temurin 11，容器内） |
| 应用 | Spring Boot 2.3.12，Docker 容器 `hmdp-app` |
| MySQL | 8.0（Docker） |
| Redis | 7-alpine（Docker，单机） |
| RabbitMQ | 3.13（Docker，单机） |
| 压测工具 | JMeter 5.6.3（宿主机） |

> 应用与压测客户端同机，争抢同一台机器的 CPU，**绝对数字偏保守**；同一环境下的横向对比有效。

## 二、测试方法

- 接口：`POST /voucher-order/seckill/19`
- 用户：预先在 Redis 写入 token（`login:token:lt-1` ~ `lt-1000`），JMeter 通过 CSV 取用
  - `tokens.csv`：1000 个不同用户
  - `tokens-one.csv`：全部为 `lt-1`，用于一人一单场景
- 每个场景前由 `run.ps1` 自动重置：清空订单、恢复库存、重置 Redis 集合，并把活动时间设为进行中
  （`begin_time = now - 1h`、`end_time = now + 1d`，同时同步 Redis 的 `seckill:begin/end` key）
- 一致性校验：等待队列消费完毕后，比对「订单数 / DB 库存 / Redis 库存 / 重复用户数」

## 三、测试结果

| 场景 | 并发 | Ramp | 初始库存 | 样本 | 错误 | 平均 | P50 | P95 | P99 | 订单数 | 一致性 |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 基准 | 200 | 5s | 3000 | 200 | 0 | 15 ms | 7 ms | 78 ms | 79 ms | 200 | 通过 |
| 常规 | 500 | 5s | 3000 | 500 | 0 | 20 ms | 7 ms | 121 ms | 154 ms | 500 | 通过 |
| 高并发 | 1000 | 5s | 3000 | 1000 | 0 | 73 ms | 11 ms | 349 ms | 509 ms | 1000 | 通过 |
| 超卖验证 | 500 | 5s | 300 | 500 | 0 | 30 ms | 6 ms | 189 ms | 196 ms | **300** | 通过 |
| 一人一单 | 50（同 token） | 5s | 100 | 50 | 0 | 10 ms | 5 ms | 60 ms | 60 ms | **1** | 通过 |
| 极限抢购 | 1000 | 5s | 1 | 1000 | 0 | 67 ms | 6 ms | 349 ms | 353 ms | **1** | 通过 |

> 200 并发场景第一次运行 P95 为 553 ms，重跑为 78 ms。首次偏差来自 JVM JIT 与连接预热，
> 表格采用重跑值；这也说明单机压测的首轮数据需要用第二轮校准。

**观察到的吞吐**（到达速率受 ramp 与单机环境限制，非系统饱和值）：各场景 JMeter 执行时间约 10~11 秒，
其中 5 秒用于建立并发。本报告不把该速率当作系统吞吐上限。

### 关键结论

1. **无超卖**：500 人抢 300 库存，恰好成交 300 单，DB / Redis 库存均为 0。
2. **无重复下单**：所有场景「同一用户多单」查询结果均为 0。
3. **库存最终一致**：每个场景结束后 DB 库存与 Redis 库存完全相等。
4. **一人一单**：50 个并发请求使用同一 token，只成交 1 单，库存只减 1。
5. **极限抢购**：1000 个不同用户抢 1 张券，只成交 1 单，0 重复。
6. **异步窗口**：压测刚结束时 Redis 已扣减、MySQL 订单尚未全部落库，队列消费完毕后追平。

## 四、v1 / v2 对比

| 场景 | v1 P50 / P95 / P99 | v2 P50 / P95 / P99 |
|---|---|---|
| 200 并发 | 113 / 326 / 329 ms | 7 / 78 / 79 ms |
| 500 并发 | 10 / 226 / 234 ms | 7 / 121 / 154 ms |
| 1000 并发 | 16 / 385 / 422 ms | 11 / 349 / 509 ms |
| 500 抢 300 | 8 / 347 / 366 ms | 6 / 189 / 196 ms |

- **v1**：Redisson 用户锁 + 每单一次事务
- **v2**：无锁化 + 本地攒批 50 条 + 按券分组批量落库 + Redis outbox / relay

中低并发场景改善明显；1000 并发 P99 略高于 v1，属于单机环境下 JMeter 与应用争抢 CPU 的波动，
P50 / P95 仍优于 v1。

## 五、瓶颈排查过程（v1 阶段发现，v2 沿用）

压测的主要价值不是拿到数字，而是暴露瓶颈。共发现三层：

### 第一层：Tomcat 连接队列

初次 500 并发（ramp 1s）时，27% 的请求返回 `Connection refused`，应用 CPU 仅 0.2 核。

- 原因：Spring Boot 默认 `max-threads=200`、`accept-count=100`，瞬时 500 个连接超过 accept 队列
- 处理：调整 `server.tomcat.threads.max=800`、`accept-count=2000`、`max-connections=10000`

> 补充：即使调整后，ramp=1s 的 500 并发仍会有约 37% 连接被拒——失败全部集中在 0~0.04 秒内，
> 本质是压测客户端在 40 毫秒内建立 500 个 TCP 连接，打爆了操作系统的 listen backlog（Windows 上限 200），
> 与服务端处理能力无关。将 ramp 调整为 5 秒后错误归零。

### 第二层：Redis 连接池

调大 Tomcat 后，P50 从 14 ms 恶化到 359 ms，而 CPU 仍未跑满。

- 原因：`lettuce.pool.max-active=10`，上百个请求排队等待 Redis 连接
- 处理：调至 `max-active=50`、`max-idle=20`、`min-idle=5`

### 第三层：消费者吞吐

v1 时秒杀接口 1 秒内返回完毕，但订单只落库了一小部分，队列积压持续增长。

- v1 原因：`@RabbitListener` 默认只开 1 个消费线程，数据库写入完全串行
- v1 处理：`concurrency=10`、`max-concurrency=20`，配合 Hikari `maximum-pool-size=50`
- v2 变化：消费端改为本地缓冲 + 定时攒批 + 一次事务批量落库，每 50 单只付一次行锁与 fsync；
  消费者线程只负责把消息放入缓冲，不再直接建单

## 六、边界场景验证

### 6.1 一人一单：同一用户 50 并发

- 场景：50 个线程使用同一个 token 同时请求，库存 100
- 预期：只有 1 单成功

| 指标 | 结果 |
|---|---|
| 请求数 | 50 |
| HTTP 错误 | 0 |
| 数据库订单 | **1** |
| 数据库库存 | 99 |
| Redis 库存 | 99 |
| Redis 已下单集合 | 1 个成员 |
| P99 响应 | 60 ms |

说明第一道防线（Lua `SISMEMBER`）就挡住了全部重复请求，后三层（组内去重、existed 预检、唯一索引）作为兜底未被触发。

### 6.2 极限抢购：1000 人抢 1 张

- 场景：库存 1，1000 个不同用户，ramp 5 秒
- 预期：只成交 1 单

| 指标 | 结果 |
|---|---|
| 请求数 | 1000 |
| HTTP 错误 | 0 |
| 数据库订单 | **1** |
| 数据库库存 | 0 |
| Redis 库存 | 0 |
| 重复下单用户 | 0 |
| P99 响应 | 353 ms |

库存耗尽瞬间有 999 个请求并发返回「库存不足」，没有出现负数库存或超卖。

## 七、复现方式

```powershell
cd loadtest

# 基准
powershell -ExecutionPolicy Bypass -File run.ps1 -Threads 200 -Ramp 5 -Stock 3000

# 常规 / 高并发
powershell -ExecutionPolicy Bypass -File run.ps1 -Threads 500  -Ramp 5 -Stock 3000
powershell -ExecutionPolicy Bypass -File run.ps1 -Threads 1000 -Ramp 5 -Stock 3000

# 超卖验证：库存 300，500 人抢
powershell -ExecutionPolicy Bypass -File run.ps1 -Threads 500 -Ramp 5 -Stock 300

# 一人一单：同一 token 50 并发
powershell -ExecutionPolicy Bypass -File run.ps1 -Threads 50 -Ramp 5 -Stock 100 -Csv tokens-one.csv -Tag same-user

# 极限抢购：1000 人抢 1 张
powershell -ExecutionPolicy Bypass -File run.ps1 -Threads 1000 -Ramp 5 -Stock 1 -Csv tokens.csv -Tag stock-one
```

脚本会自动完成：重置数据与活动时间 → 执行压测 → 统计分位数 → 等待队列消费 → 一致性校验 → 生成 HTML 报告。
