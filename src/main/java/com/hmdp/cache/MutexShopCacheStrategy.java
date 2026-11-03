package com.hmdp.cache;

import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONUtil;
import com.hmdp.entity.Shop;
import com.hmdp.mapper.ShopMapper;
import com.hmdp.utils.RedisConstants;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * 缓存击穿方案一：互斥锁重建（默认策略）。
 *
 * <p>流程：查缓存 -> 未命中则抢锁 -> 抢到锁的线程回源数据库并回填缓存 ->
 * 未抢到锁的线程短暂轮询缓存，避免大量请求同时打到数据库。</p>
 *
 * <p>同时处理：缓存穿透（空值缓存）、缓存雪崩（TTL 附加随机值）。</p>
 */
@Slf4j
@Component
@ConditionalOnProperty(name = "hmdp.cache.strategy", havingValue = "mutex", matchIfMissing = true)
public class MutexShopCacheStrategy implements ShopCacheStrategy {

    /** 未抢到锁时的最大等待次数与间隔，超过后直接回源（不回填缓存） */
    private static final int WAIT_TIMES = 20;
    private static final long WAIT_INTERVAL_MS = 20L;

    private final StringRedisTemplate redis;
    private final ShopMapper shopMapper;

    public MutexShopCacheStrategy(StringRedisTemplate redis, ShopMapper shopMapper) {
        this.redis = redis;
        this.shopMapper = shopMapper;
    }

    @Override
    public Shop get(Long shopId) {
        String cacheKey = RedisConstants.CACHE_SHOP_KEY + shopId;

        // 1. 查缓存：非空即命中；空串表示商户不存在（防穿透标记）
        String json = redis.opsForValue().get(cacheKey);
        if (json != null) {
            return StrUtil.isBlank(json) ? null : JSONUtil.toBean(json, Shop.class);
        }

        // 2. 未命中，尝试抢锁重建
        RedisMutex mutex = new RedisMutex(RedisConstants.LOCK_SHOP_KEY + shopId, redis);
        if (!mutex.tryLock(RedisConstants.LOCK_SHOP_TTL)) {
            return waitForRebuild(cacheKey, shopId);
        }

        try {
            // 3. 双重检查：上锁期间可能已被其他线程写入
            json = redis.opsForValue().get(cacheKey);
            if (json != null) {
                return StrUtil.isBlank(json) ? null : JSONUtil.toBean(json, Shop.class);
            }

            // 4. 回源数据库
            Shop shop = shopMapper.selectById(shopId);
            if (shop == null) {
                redis.opsForValue().set(cacheKey, "",
                        RedisConstants.CACHE_NULL_TTL + randomSeconds(3), TimeUnit.MINUTES);
                return null;
            }
            redis.opsForValue().set(cacheKey, JSONUtil.toJsonStr(shop),
                    RedisConstants.CACHE_SHOP_TTL + randomSeconds(30), TimeUnit.MINUTES);
            return shop;
        } finally {
            mutex.unlock();
        }
    }

    /**
     * 未抢到锁时轮询等待重建结果，避免所有线程同时打到数据库。
     */
    private Shop waitForRebuild(String cacheKey, Long shopId) {
        for (int i = 0; i < WAIT_TIMES; i++) {
            try {
                Thread.sleep(WAIT_INTERVAL_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            String json = redis.opsForValue().get(cacheKey);
            if (json != null) {
                return StrUtil.isBlank(json) ? null : JSONUtil.toBean(json, Shop.class);
            }
        }
        log.warn("等待缓存重建超时，直接回源数据库: shopId={}", shopId);
        return shopMapper.selectById(shopId);
    }

    private long randomSeconds(int bound) {
        return ThreadLocalRandom.current().nextLong(bound);
    }
}
