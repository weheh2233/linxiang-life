# 秒杀接口压测报告

## 一、测试环境

| 项 | 值 |
|---|---|
| CPU | AMD Ryzen 7 8745H（8 核 16 线程） |
| 内存 | 16 GB |
| 操作系统 | Windows 11 |
| JDK | JDK 11 (Microsoft OpenJDK 11.0.32) |
| 应用 | Spring Boot 2.3.12，与压测客户端同机 |
| MySQL | 8.4（本机） |
| Redis | 7（Docker，单机） |
| RabbitMQ | 3.13（Docker，单机） |
| 压测工具 | JMeter 5.6.3 |

> 单机压测：客户端与服务端争抢同一台机器的 CPU，**绝对数字偏保守**，但同一环境下的横向对比有效。

## 二、测试方法

- 接口：`POST /voucher-order/seckill/{voucherId}`
- 用户：预先在 Redis 写入 1000 个 token（`login:token:lt-1` ~ `lt-1000`），JMeter 通过 CSV 每个线程取一个，模拟 1000 个不同用户
- 每次测试前重置：清空订单表、恢复库存、清空 Redis 已下单集合
- 一致性校验：等待队列消费完毕后，比对「订单数 / DB 库存 / Redis 库存 / 重复用户数」

## 三、测试结果

| 场景 | 并发 | Ramp | 初始库存 | 样本 | 错误 | 平均 | P50 | P95 | P99 | 订单数 | 一致性 |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 基准 | 200 | 1s | 3000 | 200 | 0 | 142 ms | 113 ms | 326 ms | 329 ms | 200 | 通过 |
| 常规 | 500 | 5s | 3000 | 500 | 0 | 41 ms | 10 ms | 226 ms | 234 ms | 500 | 通过 |
| 高并发 | 1000 | 5s | 3000 | 1000 | 0 | 79 ms | 16 ms | 385 ms | 422 ms | 1000 | 通过 |
| 超卖验证 | 500 | 5s | 300 | 500 | 0 | 58 ms | 8 ms | 347 ms | 366 ms | **300** | 通过 |

**观察到的吞吐**（到达速率受 ramp 限制，非系统饱和值）：200 并发约 187 req/s，1000 并发约 242 req/s。

### 关键结论

1. **无超卖**：500 人抢 300 库存，恰好成交 300 单，数据库库存归 0。
2. **无重复下单**：所有场景下「同一用户多单」的查询结果均为 0。
3. **Redis 与 MySQL 库存最终一致**：每个场景结束后两个库存值完全相等。
4. **异步链路的最终一致窗口**：压测刚结束时 Redis 已扣减、MySQL 订单尚未全部落库（曾观察到相差 160 单），队列消费完毕后追平。

## 四、瓶颈排查过程

压测的主要价值不是拿到数字，而是暴露瓶颈。共发现三层：

### 第一层：Tomcat 连接队列

初次 500 并发（ramp 1s）时，27% 的请求返回 `Connection refused`，应用 CPU 仅 0.2 核。

- 原因：Spring Boot 默认 `max-threads=200`、`accept-count=100`，瞬时 500 个连接超过 accept 队列
- 处理：调整 `server.tomcat.threads.max=800`、`accept-count=2000`、`max-connections=10000`

> 补充：即调整后，ramp=1s 的 500 并发仍会有约 37% 连接被拒——失败全部集中在 0~0.04 秒内，
> 本质是压测客户端在 40 毫秒内建立 500 个 TCP 连接，打爆了操作系统的 listen backlog（Windows 上限 200），
> 与服务端处理能力无关。将 ramp 调整为 5 秒后错误归零。

### 第二层：Redis 连接池

调大 Tomcat 后，P50 从 14ms 恶化到 359ms，而 CPU 仍未跑满。

- 原因：`lettuce.pool.max-active=10`，上百个请求排队等待 Redis 连接
- 处理：调至 `max-active=50`、`max-idle=20`、`min-idle=5`

### 第三层：消费者并发

秒杀接口 1 秒内返回完毕，但订单只落库了一小部分，队列积压 138 条且持续增长。

- 原因：Spring AMQP 的 `@RabbitListener` 默认只开 **1 个消费线程**，数据库写入完全串行
- 处理：`listener.simple.concurrency=10`、`max-concurrency=20`，配合 Hikari `maximum-pool-size=50`

## 五、复现方式

```powershell
cd loadtest

# 200 并发，库存 3000
powershell -ExecutionPolicy Bypass -File run.ps1 -Threads 200

# 1000 并发
powershell -ExecutionPolicy Bypass -File run.ps1 -Threads 1000 -Ramp 5

# 超卖验证：库存 300，500 人抢
powershell -ExecutionPolicy Bypass -File run.ps1 -Threads 500 -Ramp 5 -Stock 300
```

脚本会自动完成：重置数据 → 执行压测 → 统计分位数 → 等待队列消费 → 一致性校验，并生成 HTML 报告。
## 六、边界场景验证

除了常规并发，还验证了两个最容易出问题的边界。

### 6.1 一人一单：同一用户 50 并发

- 场景：50 个线程**使用同一个 token** 同时请求，库存 100
- 预期：只有 1 单成功

| 指标 | 结果 |
|---|---|
| 请求数 | 50 |
| HTTP 错误 | 0 |
| 数据库订单 | **1** |
| 数据库库存 | 99 |
| Redis 库存 | 99 |
| Redis 已下单集合 | 1 个成员 |
| P99 响应 | 137 ms |

**拦截层次分析**（查应用日志）：

```
Lua SISMEMBER 拦截        49 次（推测，无 count 校验日志）
count 校验触发             0 次
唯一索引冲突               0 次
```

说明**第一道防线（Lua 中的 SISMEMBER）就挡住了全部重复请求**，
后两层（count 校验、唯一索引）作为兜底没有被触发。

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

库存耗尽瞬间有 999 个请求并发返回「库存不足」，没有出现负数库存或超卖。
