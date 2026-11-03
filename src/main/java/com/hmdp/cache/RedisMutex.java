package com.hmdp.cache;

import cn.hutool.core.lang.UUID;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.util.Collections;
import java.util.concurrent.TimeUnit;

/**
 * 基于 Redis 的简易互斥锁。
 *
 * <p>与 {@code SimpleRedisLock} 的区别：持有者标识在构造实例时生成并保存，
 * 因此可以在与加锁不同的线程中释放。逻辑过期策略需要在异步线程里重建缓存，
 * 若沿用基于 {@code Thread.currentThread().getId()} 的实现，释放时校验必然失败。</p>
 */
public class RedisMutex {

    private static final DefaultRedisScript<Long> UNLOCK_SCRIPT;

    static {
        UNLOCK_SCRIPT = new DefaultRedisScript<>();
        UNLOCK_SCRIPT.setLocation(new ClassPathResource("unlock.lua"));
        UNLOCK_SCRIPT.setResultType(Long.class);
    }

    private final String key;
    private final String ownerToken;
    private final StringRedisTemplate redis;

    public RedisMutex(String key, StringRedisTemplate redis) {
        this.key = key;
        this.ownerToken = UUID.randomUUID().toString(true);
        this.redis = redis;
    }

    /**
     * 尝试加锁，不等待。
     *
     * @param leaseSeconds 锁的自动过期时间，防止宕机导致死锁
     * @return 是否加锁成功
     */
    public boolean tryLock(long leaseSeconds) {
        Boolean success = redis.opsForValue()
                .setIfAbsent(key, ownerToken, leaseSeconds, TimeUnit.SECONDS);
        return Boolean.TRUE.equals(success);
    }

    /**
     * 释放锁。通过 Lua 脚本保证“判断持有者 + 删除”的原子性，避免误删他人锁。
     */
    public void unlock() {
        redis.execute(UNLOCK_SCRIPT, Collections.singletonList(key), ownerToken);
    }
}
