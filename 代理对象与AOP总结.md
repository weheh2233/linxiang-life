# 代理对象与 Spring AOP 知识总结

> 本文基于 hm-dianping 项目整理，涵盖动态代理原理、Spring AOP 执行机制、`@Transactional` 失效场景、以及面试常见八股。

---

## 一、问题起点：为什么需要代理

`@Transactional`、`@Cacheable`、`@Async`、`@PreAuthorize` 这类注解本质上是**横切关注点**——它们不属于任何单个业务方法，却要包住很多业务方法。

目标语义：

```
开始事务
    ↓
执行你的方法
    ↓
提交事务 / 异常回滚
```

**关键约束：这些逻辑必须发生在方法调用之前和之后，不能写在方法体内。**

原因：方法体一旦开始执行，就意味着方法已经被调用，此时再 `tx.begin()` 已经晚了一步。方法无法包住自己。

所以必须由**调用方**或**调用方与被调方法之间的某一层**来完成。Spring 选择了后者，即**代理**。

---

## 二、静态代理

手写一个实现同一接口的壳类：

```java
public class VoucherOrderServiceProxy implements IVoucherOrderService {

    private final IVoucherOrderService target;

    public VoucherOrderServiceProxy(IVoucherOrderService target) {
        this.target = target;
    }

    @Override
    public void createVoucherOrder(VoucherOrder order) {
        tx.begin();                                  // 前置逻辑
        try {
            target.createVoucherOrder(order);        // 调用真实对象
            tx.commit();
        } catch (Exception e) {
            tx.rollback();
            throw e;
        }
    }
}
```

**缺点：**

- 每个接口方法都要手写一遍代理逻辑
- 接口新增方法，代理类必须同步修改
- 类多、方法多时无法维护

静态代理只适合极少量场景，Spring 不会用它。

---

## 三、动态代理

代理类**不在源码中**，由程序在**运行时生成字节码**并加载。

Spring AOP 支持两种实现。

### 3.1 JDK 动态代理

基于 `java.lang.reflect.Proxy` 和 `InvocationHandler`。

```java
IVoucherOrderService proxy = (IVoucherOrderService) Proxy.newProxyInstance(
        target.getClass().getClassLoader(),
        target.getClass().getInterfaces(),
        new InvocationHandler() {
            @Override
            public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
                tx.begin();
                try {
                    Object result = method.invoke(target, args);
                    tx.commit();
                    return result;
                } catch (Exception e) {
                    tx.rollback();
                    throw e;
                }
            }
        });
```

**特点：**

- 生成的代理类形如 `com.sun.proxy.$Proxy123`，**实现与目标类相同的接口**
- 代理类和目标类是**兄弟关系**，不是父子
- **目标类必须实现接口**
- 只能代理接口中声明的方法，类自己的 public 方法代理不到

### 3.2 CGLIB

基于字节码生成（ASM）创建目标类的**子类**。

```java
Enhancer enhancer = new Enhancer();
enhancer.setSuperclass(VoucherOrderServiceImpl.class);
enhancer.setCallback(new MethodInterceptor() {
    @Override
    public Object intercept(Object obj, Method method, Object[] args, MethodProxy proxy) throws Throwable {
        tx.begin();
        try {
            Object result = proxy.invokeSuper(obj, args);
            tx.commit();
            return result;
        } catch (Exception e) {
            tx.rollback();
            throw e;
        }
    }
});
IVoucherOrderService proxy = (IVoucherOrderService) enhancer.create();
```

**特点：**

- 生成的类形如 `VoucherOrderServiceImpl$$EnhancerBySpringCGLIB$$a1b2c3`
- 代理类是目标类的**子类**，通过重写方法 + `super` 调用来拦截
- **目标类不能是 `final` 类，方法不能是 `final` 或 `private`**（子类无法重写）
- 不要求实现接口，能代理普通类

### 3.3 对比表

| 维度 | JDK 动态代理 | CGLIB |
|---|---|---|
| 实现方式 | 实现同一接口 | 生成子类 |
| 关系 | 兄弟 | 父子 |
| 前置要求 | 目标类必须实现接口 | 目标类不能 final、方法不能 final/private |
| 代理范围 | 仅接口方法 | 可覆盖的所有方法 |
| 生成效率 | 快 | 慢（首次加载字节码） |
| 执行效率 | 反射调用，早期较慢 | 直接调用，较快 |
| 依赖 | JDK 自带 | 引入 cglib / spring-core 内置 |

### 3.4 Spring 如何选择

```java
@EnableAspectJAutoProxy(proxyTargetClass = false)  // 有接口用 JDK，无接口用 CGLIB
@EnableAspectJAutoProxy(proxyTargetClass = true)   // 强制全部用 CGLIB
```

- `proxyTargetClass = false`（默认）：目标类有接口 → JDK；没有接口 → CGLIB
- `proxyTargetClass = true`：一律 CGLIB
- **Spring Boot 2.x 起默认 `spring.aop.proxy-target-class=true`，即默认 CGLIB**

本项目：

```java
@EnableAspectJAutoProxy(exposeProxy = true)   // HmDianPingApplication.java:10
```

未显式设置 `proxyTargetClass`，实际以 Spring Boot 自动配置为准（通常是 CGLIB）。

**无论在哪种模式下，行为语义一致：外部调用先经过代理，`this` 调用绕过代理。**

---

## 四、Spring AOP 的执行链路

```
① 容器启动
   AnnotationAwareAspectJAutoProxyCreator（一个 BeanPostProcessor）
   扫描所有 Bean，找出被切点匹配的方法

② Bean 初始化完成（postProcessAfterInitialization）
   如果该类需要增强，生成代理对象放入容器

③ 依赖注入
   Controller / Service 注入的是代理对象，不是原始对象

④ 调用发生
   外部调用 → 代理 → 前置通知 → 原始方法 → 后置通知 → 返回
```

### 4.1 运行时对象关系（CGLIB 模式）

```
┌─────────────────────────────┐
│ 代理对象 B（容器中的 Bean）    │
│   createVoucherOrder() {    │
│       BEGIN                 │
│       super.createVoucherOrder();   ← 调用原始对象 A
│       COMMIT                │
│   }                         │
│   ┌─────────────────────┐   │
│   │ 原始对象 A（this）    │   │
│   │   createVoucherOrder()│  │
│   └─────────────────────┘   │
└─────────────────────────────┘
```

- 外部注入、外部调用的都是 **B**
- 方法体内的 `this` 是 **A**
- A 内部 `this.xxx()` 不经过 B，注解不生效

### 4.2 注解为什么必须被"解释"

`@Transactional` 在 JVM 看来只是一个元数据标记，JVM 不认识"事务"。

注解必须有**解释器**：

- Spring 在创建代理时读取注解属性（`rollbackFor`、`isolation`、`propagation` 等）
- 把注解翻译成对 `PlatformTransactionManager` 的调用

**注解是说明书，代理是读者。没有读者，说明书就是一张纸。**

---

## 五、本项目中的代理使用

### 5.1 相关代码

```java
// VoucherOrderServiceImpl.java
private IVoucherOrderService proxy;                                         // :67

public Result seckillVoucher(Long voucherId) {
    ...
    proxy = (IVoucherOrderService) AopContext.currentProxy();               // :203
    return Result.ok(orderId);
}

private void handleVoucherOrder(VoucherOrder voucherOrder) {                // :162
    ...
    proxy.createVoucherOrder(voucherOrder);                                 // :173
}

@Transactional
public void createVoucherOrder(VoucherOrder voucherOrder) { ... }           // :267
```

### 5.2 为什么需要绕这一圈

```java
// 错误写法：this 调用绕过代理，事务失效
this.createVoucherOrder(order);
```

`createVoucherOrder` 上有 `@Transactional`，必须通过代理对象调用才能开启事务。所以：

1. 在 `seckillVoucher` 中通过 `AopContext.currentProxy()` 取得代理对象
2. 存入成员字段 `proxy`
3. 在消费线程 `handleVoucherOrder` 中通过 `proxy` 调用

### 5.3 为什么必须跨线程传递

`AopContext.currentProxy()` 底层是 **ThreadLocal**：

- 请求线程经过代理 → ThreadLocal 有值 → 能取到
- 消费线程由 `Executors.newSingleThreadExecutor()` 创建，从未经过代理 → ThreadLocal 为空 → 调用会抛 `IllegalStateException: Cannot find current proxy`

所以只能由请求线程取出来，通过成员字段传给消费线程。

### 5.4 这套写法的缺陷

| 问题 | 说明 |
|---|---|
| 时序竞争 | 消息已在 Lua 中 `XADD` 入队，而 `proxy` 在 203 行才赋值，消费线程可能先读到消息 → NPE |
| 启动空值 | 消费线程在 `@PostConstruct` 启动，若重启后 Redis 有残留消息且无新请求，`proxy` 永远为 null |

---

## 六、两种获取代理对象的方式

### 6.1 `AopContext.currentProxy()`

```java
@EnableAspectJAutoProxy(exposeProxy = true)   // 必须开启
...
IVoucherOrderService proxy = (IVoucherOrderService) AopContext.currentProxy();
```

**原理：** 代理对象执行方法前，把自己放入当前线程的 ThreadLocal；方法内可随时取出。

**限制：**

- 必须开启 `exposeProxy = true`
- **只能在经过代理的线程中调用**，异步线程、线程池回调里都会抛异常

### 6.2 `@Lazy` 自注入（推荐）

```java
@Lazy
@Autowired
private IVoucherOrderService self;

public void doSomething() {
    self.createVoucherOrder(order);   // 走代理，事务生效
}
```

**原理：** 容器注入的 Bean 本身就是代理对象。`@Lazy` 避免"自己注入自己"被判定为循环依赖。

**优点：**

- 启动即就绪，不存在时序问题
- **任意线程可用**，不依赖 ThreadLocal
- 不需要 `exposeProxy`

**注意：** Spring Boot 2.6+ 默认 `spring.main.allow-circular-references=false`，自注入必须加 `@Lazy`。

### 6.3 第三种：拆成独立 Bean

把 `createVoucherOrder` 放进另一个 Service，注入后调用。跨 Bean 调用天然经过代理。**微服务架构下，业务本来就在不同服务/不同 Bean 中，这个问题自然消失。**

### 6.4 三种方式对比

| 方式 | 跨线程可用 | 需要 exposeProxy | 启动顺序安全 | 推荐度 |
|---|---|---|---|---|
| `AopContext.currentProxy()` | 否 | 是 | 依赖调用时机 | 中 |
| `@Lazy` 自注入 | 是 | 否 | 是 | 高 |
| 拆独立 Bean | 是 | 否 | 是 | 高（架构最干净） |

---

## 七、面试八股

### Q1：什么是 AOP？Spring AOP 的实现原理？

**答：** AOP（面向切面编程）把日志、事务、缓存等横切逻辑从业务代码中抽离，统一织入目标方法。

Spring AOP 基于**动态代理**实现：

1. 启动时由 `AnnotationAwareAspectJAutoProxyCreator`（`BeanPostProcessor`）扫描切点
2. 在 Bean 初始化后，对匹配的 Bean 生成代理对象
3. 调用时代理先执行通知（Advice），再调用目标方法

底层有两种代理：JDK 动态代理和 CGLIB。

### Q2：JDK 动态代理和 CGLIB 的区别？

**答：**

- **JDK**：基于接口，`Proxy.newProxyInstance` 生成实现同一接口的代理类，通过 `InvocationHandler` 反射调用目标方法。要求目标类实现接口。
- **CGLIB**：基于继承，通过 ASM 生成目标类的子类，重写方法并在其中调用 `super`。要求目标类不能是 `final`，方法不能是 `final`/`private`。
- Spring 默认有接口时用 JDK，无接口时用 CGLIB；Spring Boot 2.x 默认全部用 CGLIB（`proxyTargetClass=true`）。

### Q3：为什么同类内部 `this` 调用会导致 `@Transactional` 失效？

**答：** `@Transactional` 由代理对象的拦截逻辑实现。`this` 指向的是原始对象，不是代理对象，`this.createXxx()` 是原始对象直接调用自身方法，没有经过代理，因此事务增强不会执行。

**解决方案：**

1. `@Lazy` 自注入，用 `self.createXxx()`
2. `AopContext.currentProxy()`（需 `exposeProxy=true`）
3. 把方法抽到另一个 Bean 中调用
4. 手写 `PlatformTransactionManager` 模板代码（不推荐）

### Q4：`@Transactional` 还有哪些失效场景？

**答：**

| 场景 | 原因 |
|---|---|
| 同类自调用 | 绕过代理 |
| 方法为 `private` / `final` / `static` | 代理无法拦截 |
| 类未被 Spring 管理（`new` 出来的对象） | 根本没有代理 |
| 异常被 `catch` 且未重新抛出 | 事务管理器感知不到异常 |
| 抛出受检异常（`Exception` 子类） | 默认只回滚 `RuntimeException` 和 `Error`，需 `rollbackFor = Exception.class` |
| 多线程调用 | 事务绑定在 ThreadLocal 的连接上，子线程不在同一事务 |
| 数据库引擎不支持事务（如 MyISAM） | 存储引擎限制 |
| 传播行为设置为 `NOT_SUPPORTED` / `NEVER` | 主动不启用事务 |

### Q5：`@Transactional` 默认回滚哪些异常？

**答：** 默认只回滚 `RuntimeException` 及其子类和 `Error`。**受检异常不会回滚**，需要显式配置：

```java
@Transactional(rollbackFor = Exception.class)
```

这是生产代码的常见写法。

### Q6：`exposeProxy = true` 是做什么的？

**答：** 让代理对象在方法执行期间把自己放入 `AopContext`（底层 ThreadLocal），使方法内部可以通过 `AopContext.currentProxy()` 取得当前代理对象。

默认关闭，因为每个代理调用都会多一次 ThreadLocal 的 set/remove，有轻微性能开销，且属于侵入式用法。

### Q7：`AopContext.currentProxy()` 在异步线程中能取到吗？

**答：** 不能。`AopContext` 基于 ThreadLocal，值只在执行代理方法的那个线程中可见。异步线程、线程池回调中调用会抛 `IllegalStateException: Cannot find current proxy`。

需要在主线程取出代理对象后传递过去，或者改用 `@Lazy` 自注入。

### Q8：为什么自注入需要 `@Lazy`？

**答：** 自己注入自己会形成循环依赖。Spring Boot 2.6 起默认 `spring.main.allow-circular-references=false`，会导致启动失败。`@Lazy` 让 Spring 注入一个延迟解析的代理，真正使用时才去容器取 Bean，从而打破循环。

### Q9：代理对象的 `getClass()` 返回什么？

**答：**

- JDK 代理：`com.sun.proxy.$Proxy123`
- CGLIB 代理：`Xxx$$EnhancerBySpringCGLIB$$xxxx`

**不是原始类。** 所以 `obj.getClass()` 拿不到原始类信息，需要 `AopUtils.getTargetClass(obj)` 或 `AopProxyUtils.ultimateTargetClass(obj)`。

### Q10：Spring AOP 和 AspectJ 的区别？

**答：**

| 维度 | Spring AOP | AspectJ |
|---|---|---|
| 实现 | 运行时动态代理 | 编译期/加载期字节码织入 |
| 范围 | 只能拦截 Spring Bean 的方法 | 可拦截构造器、字段、静态方法 |
| 代理限制 | 受 JDK/CGLIB 限制 | 无 |
| 性能 | 运行时略有开销 | 无额外开销 |
| 复杂度 | 简单 | 需要特殊编译器/织入器 |

Spring 默认用 Spring AOP，复杂场景可集成 AspectJ。

### Q11：事务的传播行为有哪些？

**答：**

| 传播行为 | 说明 |
|---|---|
| `REQUIRED`（默认） | 有事务则加入，没有则新建 |
| `REQUIRES_NEW` | 新建事务，挂起当前事务 |
| `NESTED` | 当前事务存在时创建保存点，可局部回滚 |
| `SUPPORTS` | 有事务就加入，没有就非事务执行 |
| `NOT_SUPPORTED` | 挂起当前事务，非事务执行 |
| `MANDATORY` | 必须存在事务，否则抛异常 |
| `NEVER` | 必须无事务，否则抛异常 |

### Q12：多线程下 `@Transactional` 为什么失效？

**答：** Spring 的事务上下文（`TransactionSynchronizationManager`）和数据库连接都绑定在 **ThreadLocal** 上。子线程有自己独立的 ThreadLocal，拿不到父线程的事务，因此子线程中的数据库操作不在原事务内，也不会随父线程回滚。

---

## 八、常见误区

| 误区 | 事实 |
|---|---|
| `@Transactional` 加在方法上就一定生效 | 必须经过代理调用；`private`/`final`/自调用都失效 |
| `this.xxx()` 和 `proxy.xxx()` 效果一样 | `this` 绕过代理，事务/缓存/异步全部失效 |
| 用 `@Lazy` 自注入一定会循环依赖 | `@Lazy` 正是用来打破循环依赖的 |
| 注解本身就是功能 | 注解只是元数据，必须有代理去解释 |
| 抛出 `Exception` 事务一定回滚 | 默认不回滚受检异常，要配 `rollbackFor` |
| 异步线程里能拿到 `AopContext` | ThreadLocal 不跨线程，拿不到 |
| JDK 代理比 CGLIB 慢所以 Spring 默认用 CGLIB | 性能差异在 JDK 8 后已很小，选择主要看是否有接口；Boot 2.x 默认 CGLIB 是配置选择 |

---

## 九、速查表

```
代理对象 = Spring 给 Bean 套的壳
事务/缓存/异步/权限 = 壳里的逻辑
外部调用 → 经过壳 → 生效
this 调用 → 绕过壳 → 失效

拿壳的三种方式：
  ① AopContext.currentProxy()   → 需 exposeProxy，仅同线程可用
  ② @Lazy 自注入                → 任意线程可用，推荐
  ③ 拆到另一个 Bean            → 天然经过代理，架构最干净

@Transactional 失效四连：
  自调用 / non-public / 异常被吞 / 受检异常未配 rollbackFor

Spring Boot 2.x 默认代理：CGLIB（proxyTargetClass=true）
```

---

## 十、项目内的可改进点

1. **`VoucherOrderServiceImpl:67` 的 `proxy` 字段可删除**，改用 `@Lazy` 自注入，消除启动时序与竞态问题。
2. **`VoucherOrderServiceImpl:203` 的代理赋值时机过晚**（XADD 已入队后才赋值），存在 NPE 窗口。
3. **项目根目录的 `@EnableAspectJAutoProxy(exposeProxy = true)`** 若改用自注入后，可以不再需要 `exposeProxy`。
4. 微服务化后，`order-svc` 的 Listener 与 Service 是跨 Bean 调用，事务天然生效，本节所有绕行方案都不再需要。
