# 黑马点评（hm-dianping）爆改计划

> 版本：v1.0  
> 日期：2026-10-31  
> 基线代码：`D:\Idea\IDEA_Projects\hm-dianping`  
> 目标：在**保留现有业务链路**的前提下，补齐消息队列、搜索引擎与工程化能力，形成可用于简历与面试的完整后端项目。

---

## 一、项目定位

**不做**功能扩张，**只做**技术深化。

```
业务：本地生活平台（商户 / 优惠券秒杀 / 探店笔记 / 关注 Feed / 签到）
定位：单体主业务 + 可选独立搜索服务
关键词：Redis 高并发、RabbitMQ 异步解耦、Elasticsearch 检索、Docker 部署
```

简历上的一句话定位：

> 基于黑马点评业务重构的本地生活服务平台，重点解决高并发秒杀下的库存一致性、消息可靠性与搜索性能问题。

---

## 二、现状盘点

### 2.1 已具备的能力

| 模块 | 现有实现 | 代码位置 |
|---|---|---|
| 登录鉴权 | Token + Redis Hash，双拦截器（刷新 / 校验） | `interceptor/RefreshTokenInterceptor`、`LoginInterceptor` |
| 商户缓存 | 穿透（空值缓存）、击穿（互斥锁）、逻辑过期三套实现 | `ShopServiceImpl`、`CacheClient` |
| 附近商户 | Redis GEO | `ShopServiceImpl` |
| 秒杀 | Lua 原子预扣 + Redis Stream 消费者组 + Redisson 锁 | `seckill.lua`、`VoucherOrderServiceImpl` |
| 一人一单 | Lua SADD + 数据库 count 校验 | `seckill.lua`、`createVoucherOrder` |
| 点赞排行 | Sorted Set | `BlogServiceImpl` |
| 关注 Feed | Sorted Set + 滚动分页 | `FollowServiceImpl`、`ScrollResult` |
| 签到统计 | Bitmap + `bitField` 连续天数 | `UserServiceImpl.sign/signCount` |
| 分布式锁 | Redisson + 自研 `SimpleRedisLock` | `RedissonConfig`、`SimpleRedisLock` |

**技术栈现状**：Spring Boot 2.3.12 / Java 8 / MyBatis-Plus 3.4.3 / Redis(Lettuce) / Redisson 3.13.6 / MySQL 8 单模块应用。

### 2.2 关键缺陷（本次改造必须处理）

| 编号 | 缺陷 | 位置 | 影响 |
|---|---|---|---|
| D1 | `proxy` 为实例字段，在 `seckillVoucher()` 中赋值 | `VoucherOrderServiceImpl:203` | 并发下被其他线程覆盖，事务代理错乱 |
| D2 | `handlePendingList()` 使用 `ReadOffset.from("0")` | `VoucherOrderServiceImpl` | 读的是全量消息而非 pending list，异常时会重放整条流，产生重复订单 |
| D3 | `tb_voucher_order` 仅有主键，无 `(user_id, voucher_id)` 唯一索引 | `hmdp.sql` | 幂等完全依赖锁，锁失效即重复下单 |
| D4 | 缓存锁 `unLock()` 直接 `DELETE`，未校验持有者 | `ShopServiceImpl` | 可能误删他人锁 |
| D5 | 下单失败（库存扣减失败）后不回补 Redis 库存 | `VoucherOrderServiceImpl` | Redis 与 DB 库存长期偏离，少卖 |
| D6 | 缓存三套实现并存，注释代码 4 处 | `ShopServiceImpl.queryById` | 可维护性差，面试时讲不清取舍 |

### 2.3 完全缺失的能力

- RabbitMQ（当前用 Redis Stream 模拟队列）
- Elasticsearch
- Docker / docker-compose
- 全局异常处理、参数校验、统一错误码
- 接口文档（Knife4j / OpenAPI）
- 单元测试、压测脚本、README

---

## 三、改造总原则

1. **不重写业务**：Controller 路径、Entity、Mapper 不动。
2. **不动前端**：演示通过 Knife4j + JMeter 报告，不补页面。
3. **不做过度微服务**：不引入 Nacos / Sentinel / Seata / 网关；搜索服务拆分列为可选。
4. **每一步可独立交付**：任一批次完成后项目都应处于可运行状态。
5. **所有结论必须可测**：性能数字必须来自实际压测，禁止编造。

---

## 四、批次计划

### 批次一：缺陷修复与代码收敛（P0）

> 目标：把"跟教程敲的"变成"自己调过的"。  
> 工期：**2 天**  
> 交付：可运行 + 6 个 bug 修复 + 一份 `FIXES.md` 记录

#### 任务清单

| ID | 任务 | 文件 | 验收标准 |
|---|---|---|---|
| T1.1 | `proxy` 改为方法内局部变量或构造注入自身代理 | `VoucherOrderServiceImpl` | 并发 200 线程压测无代理错乱 |
| T1.2 | 重写 pending list 处理：`XPENDING` 查询 + `XCLAIM` 认领 + 失败计数 | `VoucherOrderServiceImpl` | 手动制造异常后，消息可被重新消费且不重复建单 |
| T1.3 | `tb_voucher_order` 增加唯一索引 `uk_user_voucher(user_id, voucher_id)` | `hmdp.sql` | 并发重复下单返回失败而非插入两条 |
| T1.4 | 捕获 `DuplicateKeyException` 作为幂等兜底 | `createVoucherOrder` | 去掉 Redis 锁仍不重复 |
| T1.5 | 下单失败回补库存（`INCRBY stock +1`、`SREM order`） | `VoucherOrderServiceImpl` | 压测后 Redis 库存 + 订单数 = 初始库存 |
| T1.6 | 缓存锁改 Lua 校验持有者后删除 | `ShopServiceImpl` | 用 `SimpleRedisLock` 替换手写 tryLock/unLock |
| T1.7 | 清理注释代码，缓存策略抽为可切换实现 | `ShopServiceImpl`、新增 `CacheStrategy` | 代码行数下降 30%，`queryById` 只剩策略调用 |

#### 关键改造示意（T1.2）

```java
// 错误做法（现状）：读的是 Stream 全量
List<MapRecord<String, Object, Object>> list = redis.opsForStream().read(
        Consumer.from("g1", "c1"),
        StreamReadOptions.empty().count(1),
        StreamOffset.create(queueName, ReadOffset.from("0")));  // ← 重放全量

// 正确做法：先查 pending，再 claim
PendingMessagesSummary pending = redis.opsForStream()
        .pending(queueName, "g1");
List<MapRecord<String, Object, Object>> claimed = redis.opsForStream().claim(
        queueName, "g1", "c1", Duration.ofMinutes(1), pending.getTotalPendingMessages() > 0
                ? pending.getMinId() : null);
```

> 注：若批次二已完成 MQ 迁移，本项可作为历史修复记录保留在 `FIXES.md`，不必维护两套实现。**建议先做 T1.2 并把结论写进文档，再迁移 MQ**，这样面试时可以讲"我先修了原实现，再换掉它"。

---

### 批次二：Redis Stream → RabbitMQ（核心亮点）

> 工期：**4 天**  
> 交付：秒杀下单全链路异步化 + 可靠投递 + 死信 + 补偿

#### 2.1 为什么不是简单替换

Lua 中的 `XADD` 与扣库存处于**同一 Redis 实例内**，是原子的。改用 RabbitMQ 后，"扣库存"与"发消息"跨越两个系统，原子性丢失。必须在设计上解决。

#### 2.2 方案：Lua 预扣 + 发送补偿

```
请求
 ├─ Lua：库存判断 + 一人一单去重 + 预扣（DECR / SADD）
 │    └─ 返回 1（无库存）/ 2（重复下单）→ 直接失败
 ├─ 返回 0：Java 侧发送 RabbitMQ（publisher confirm）
 │    ├─ ack 成功 → 返回 orderId，前端轮询订单状态
 │    └─ nack / 超时（3 次重试后）→ 补偿：INCRBY stock +1、SREM 用户
 └─ 消费者：手动 ack + 幂等校验 + 本地事务建单
      └─ 失败 → 重试 3 次 → 死信队列 → 补偿任务 / 人工处理
```

#### 2.3 任务清单

| ID | 任务 | 新增/修改 | 验收标准 |
|---|---|---|---|
| T2.1 | 改造 `seckill.lua`：删除 `xadd`，仅保留库存与去重 | `seckill.lua` | 脚本返回 0/1/2，不再写 Stream |
| T2.2 | 新增 MQ 配置：订单交换机、队列、路由键、死信交换机、死信队列 | `config/RabbitMQConfig` | 启动后 RabbitMQ 控制台可见 4 个对象 |
| T2.3 | 定义消息体 `SeckillMessage`（orderId / userId / voucherId / timestamp） | `dto/SeckillMessage` | JSON 序列化正常 |
| T2.4 | 生产者：`RabbitTemplate` + ConfirmCallback + ReturnCallback | `VoucherOrderServiceImpl` | 断开 MQ 后请求返回"系统繁忙"，库存被回补 |
| T2.5 | 消费者：`@RabbitListener` + 手动 ack + `@Transactional` | `mq/SeckillOrderConsumer` | 同一消息重复投递只建一单 |
| T2.6 | 重试策略：`RetryTemplate` 3 次 + 死信队列 | `RabbitMQConfig` | 故意抛异常的消息进入死信队列 |
| T2.7 | 死信消费者：落库 + 日志告警 | `mq/DeadLetterConsumer` | 死信可在库中查到 |
| T2.8 | 补偿任务：`@Scheduled` 扫描"已预扣但无订单"的记录 | `task/SeckillCompensateTask` | 定时恢复库存 |
| T2.9 | 订单状态查询接口 `GET /voucher-order/status/{orderId}` | `VoucherOrderController` | 前端可轮询"排队中/成功" |

#### 2.4 需要写入 README 的结论

- 为什么不能靠 MQ 保证"绝对不超卖"——超卖由 Redis Lua 保证，MQ 只保证最终落库
- 重复消费的三个防护层：唯一索引、订单状态机、消费记录表
- MQ 不可用时的降级策略：直接返回"活动火爆"，不进入沙箱扣减

---

### 批次三：Elasticsearch 商户检索

> 工期：**3 天**（含拆服务 4 天）  
> 交付：`/shop/search` 接口 + MQ 增量同步 + 全量导入

#### 3.1 索引设计

```json
PUT /shop
{
  "mappings": {
    "properties": {
      "id":        { "type": "long" },
      "name":      { "type": "text", "analyzer": "ik_max_word", "search_analyzer": "ik_smart" },
      "typeId":    { "type": "keyword" },
      "address":   { "type": "text", "analyzer": "ik_max_word" },
      "avgPrice":  { "type": "integer" },
      "score":     { "type": "integer" },
      "sold":      { "type": "integer" },
      "location":  { "type": "geo_point" }
    }
  }
}
```

#### 3.2 任务清单

| ID | 任务 | 说明 | 验收标准 |
|---|---|---|---|
| T3.1 | 引入 `spring-boot-starter-data-elasticsearch` | Boot 2.3 对应 ES 7.6.2，compose 镜像需对齐 | 应用启动无版本告警 |
| T3.2 | 新增 `ShopDoc` 文档实体与 Repository | | 能按 id 读写 |
| T3.3 | 全量导入接口 `POST /shop/search/import` | 分批写入，每批 500 条 | 700 条商户数据全部入索引 |
| T3.4 | 搜索接口 `GET /shop/search` | `multi_match` + `function_score` + 高亮 | 关键词"火锅"能命中名称与地址 |
| T3.5 | 排序：距离 / 评分 / 销量 | `geo_distance` + `sort` | 传入经纬度可按距离升序 |
| T3.6 | 条件过滤：typeId、价格区间 | `bool.filter` | 过滤生效 |
| T3.7 | 增量同步：商户变更发 MQ | `shop.sync.queue` | 改一条商户，3 秒内可搜到新名称 |
| T3.8 | 幂等：以 shopId 作为 doc id | | 重复消费不产生重复文档 |
| T3.9 |（可选）拆出 `search-service` + OpenFeign | 仅当时间充裕 | 主服务通过 Feign 调用，配置超时与降级 |

#### 3.3 拆服务的前提（可选任务）

只有在 T3.1–T3.8 全部跑通后，才允许执行 T3.9。拆分边界固定为：**只拆搜索，不拆交易**。搜索服务不可用时降级为 MySQL 模糊查询，不影响下单。

---

### 批次四：工程化与交付

> 工期：**2 天**

| ID | 任务 | 验收标准 |
|---|---|---|
| T4.1 | 统一响应体 + 全局异常处理器 + 错误码枚举 | 任何异常都返回标准 JSON |
| T4.2 | 参数校验：`@Validated` + DTO 注解 | 非法参数返回 400 而非 500 |
| T4.3 | 接口文档 Knife4j | `/doc.html` 可访问 |
| T4.4 | `docker-compose.yml`：mysql / redis / rabbitmq / es / kibana / app | `docker compose up -d` 一键启动 |
| T4.5 | 多阶段 `Dockerfile` | 镜像 < 300MB |
| T4.6 | 配置外置：`application-dev.yml` / `application-docker.yml`，密码走环境变量 | 仓库中无明文密码 |
| T4.7 | JMeter 脚本：秒杀 1000 并发 | 产出 QPS / P95 / 超卖数 |
| T4.8 | README：架构图、时序图、压测报告、启动步骤 | 新人可按文档跑起来 |
| T4.9 | 清理 `target/`、`.idea/` 误提交 | `git ls-files` 干净 |

---

## 五、排期

| 周次 | 批次 | 关键产出 | 里程碑 |
|---|---|---|---|
| 第 1 周 | 批次一 | 6 个缺陷修复 + `FIXES.md` | **M1：项目可稳定运行** |
| 第 2 周 | 批次二 | MQ 异步下单 + 死信 + 补偿 | **M2：秒杀链路可讲 20 分钟** |
| 第 3 周上半 | 批次三（T3.1–T3.8） | 搜索接口 + 增量同步 | **M3：技术栈完整** |
| 第 3 周下半 | 批次四 | Docker + 压测 + README | **M4：可交付** |
| 第 4 周（可选） | T3.9 + 打磨 | 搜索服务拆分、面试问答梳理 | **M5：简历定稿** |

总工期：**3 周（不含可选拆分）**。

---

## 六、整体验收标准

- [ ] 秒杀 1000 并发压测：无超卖、无重复订单、Redis 与 DB 库存一致
- [ ] 手动杀死 RabbitMQ 消费者，消息不丢失，恢复后可继续消费
- [ ] 故意让消费失败，消息进入死信队列并可查询
- [ ] 商户改名后 3 秒内可被新关键词搜到
- [ ] 搜索服务（或 ES）停机时，下单链路不受影响
- [ ] `docker compose up -d` 后 5 分钟内全链路可用
- [ ] README 中每个性能数字都有对应的压测报告截图或 CSV

---

## 七、简历映射

| 批次 | 简历可写的内容 |
|---|---|
| 批次一 | 定位并修复消息消费 pending 逻辑缺陷、并发状态共享问题，补充数据库唯一索引作为幂等兜底 |
| 批次二 | 基于 Redis Lua + RabbitMQ 实现秒杀异步下单，通过 confirm 机制、死信队列与补偿任务保证最终一致性，接口 QPS 由 X 提升至 Y |
| 批次三 | 基于 Elasticsearch 实现商户全文检索与 GEO 距离排序，通过 RabbitMQ 同步索引变更保证最终一致性 |
| 批次四 | 使用 Docker Compose 编排全套依赖，实现一键部署；完成 1000 并发压测并输出报告 |

> 数字待压测后填写，**禁止预估**。

---

## 八、明确不做

| 项目 | 原因 |
|---|---|
| 补前端页面 | 对后端岗位边际收益接近 0，演示用 Knife4j |
| 补未完成业务（后台管理、达人入驻等） | 不增加技术深度，只增加维护成本 |
| Nacos / Sentinel / Seata / Gateway | 单服务规模下属于过度设计，且易被追问 |
| 完整微服务拆分 | 拆分边界无法自圆其说；仅保留"搜索独立"这一条可辩护的边界 |
| 分库分表、多级缓存 | 数据量级不支撑，讲了反而扣分 |

---

## 九、面试预演清单

改造完成后，以下问题必须能答：

1. 为什么 Lua 里扣库存，而不是在 Java 里加锁？
2. Redis 扣减成功但 MQ 发送失败，怎么处理？
3. 消息重复消费如何保证幂等？三层防线分别是什么？
4. 消息一直消费失败会怎样？死信队列里的消息谁来处理？
5. 为什么不用 RabbitMQ 直接保证不超卖？
6. MySQL 与 ES 的一致性怎么保证？延迟期间用户搜不到新商户怎么解释？
7. 缓存穿透、击穿、雪崩分别在你代码的哪一行处理？
8. 为什么这个项目没有拆微服务？什么情况下你会拆？
9. 压测环境是什么配置？QPS 瓶颈在哪里？
10. 如果流量再涨 10 倍，你的下一个优化点是什么？

---

## 十、风险与回滚

| 风险 | 概率 | 应对 |
|---|---|---|
| ES 版本与 Spring Data 不匹配 | 中 | 固定 ES 7.6.2 镜像，与 starter 对齐 |
| RabbitMQ 迁移破坏现有秒杀 | 中 | 新建分支开发，保留 Stream 实现作为 fallback 开关 |
| 压测数据不好看 | 中 | 如实记录，重点讲"优化前后对比"而非绝对值 |
| 时间不足 | 高 | 优先级：批次一 > 批次二 > 批次四 > 批次三 |

**优先级红线**：批次一和批次二必须完成，其余可裁剪。

---

## 附录 A：新增文件清单

```
config/RabbitMQConfig.java
config/Knife4jConfig.java
dto/SeckillMessage.java
dto/ShopDoc.java
mq/SeckillOrderConsumer.java
mq/DeadLetterConsumer.java
mq/ShopSyncProducer.java
task/SeckillCompensateTask.java
service/ShopSearchService.java
common/ResultCode.java
common/BizException.java
common/GlobalExceptionHandler.java
resources/application-dev.yml
resources/application-docker.yml
resources/db/02-index.sql
docker-compose.yml
Dockerfile
README.md
FIXES.md
```

## 附录 B：依赖清单

```xml
<!-- 消息队列 -->
<dependency>
  <groupId>org.springframework.boot</groupId>
  <artifactId>spring-boot-starter-amqp</artifactId>
</dependency>
<!-- 搜索引擎 -->
<dependency>
  <groupId>org.springframework.boot</groupId>
  <artifactId>spring-boot-starter-data-elasticsearch</artifactId>
</dependency>
<!-- 参数校验 -->
<dependency>
  <groupId>org.springframework.boot</groupId>
  <artifactId>spring-boot-starter-validation</artifactId>
</dependency>
<!-- 接口文档 -->
<dependency>
  <groupId>com.github.xiaoymin</groupId>
  <artifactId>knife4j-spring-boot-starter</artifactId>
  <version>3.0.3</version>
</dependency>
```

## 附录 C：压测方案

| 场景 | 线程数 | 时长 | 观察指标 |
|---|---|---|---|
| 秒杀（同步建单基线） | 500 | 60s | QPS、P95、超卖数 |
| 秒杀（MQ 异步建单） | 500 | 60s | QPS、P95、最终订单数 |
| 秒杀（极限） | 1000 | 60s | 错误率、库存一致性 |
| 商户查询（无缓存） | 200 | 60s | P95 |
| 商户查询（缓存 + 互斥锁） | 200 | 60s | P95、缓存命中率 |
| 商户搜索（MySQL like） | 200 | 60s | P95 |
| 商户搜索（ES） | 200 | 60s | P95 |

报告需包含：环境配置（CPU / 内存 / JVM 参数）、JMeter 原始结果、结论对比表。
