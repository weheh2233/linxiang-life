package com.hmdp.cache;

import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import com.hmdp.entity.Shop;
import com.hmdp.mapper.ShopMapper;
import com.hmdp.utils.RedisConstants;
import com.hmdp.utils.RedisData;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
/*z暂时未采用，如果使用这个请到application.yaml里写
hmdp:
  cache:
    strategy: logical
    */
/**
 * 缓存击穿方案二：逻辑过期 + 异步重建。
 *
 * <p>缓存本身不设置物理 TTL，而是在 value 中记录过期时间。读取时判断逻辑过期，
 * 过期后仍先把旧数据返回给当前请求，由后台线程异步刷新缓存，因此接口响应时间稳定。</p>
 *
 * <p>代价是过期瞬间会读到旧数据，属于最终一致。冷启动（缓存不存在）时仍会回源并写入缓存，
 * 此时不做互斥，若需要严格防止并发回源，请切换到 {@code mutex} 策略。</p>
 */
@Slf4j
@Component
@ConditionalOnProperty(name = "hmdp.cache.strategy", havingValue = "logical")
public class LogicalExpireShopCacheStrategy implements ShopCacheStrategy {

    /** 缓存重建线程池，重建失败不影响主流程 */
    private static final ExecutorService REBUILD_EXECUTOR = Executors.newFixedThreadPool(10);
    /** 重建锁的租约，避免持有线程异常退出导致死锁 */
    private static final long REBUILD_LEASE_SECONDS = 10L;

    private final StringRedisTemplate redis;
    private final ShopMapper shopMapper;
    private final long expireSeconds;

    public LogicalExpireShopCacheStrategy(StringRedisTemplate redis,
                                          ShopMapper shopMapper,
                                          @Value("${hmdp.cache.logical-expire-seconds:20}") long expireSeconds) {
        this.redis = redis;
        this.shopMapper = shopMapper;
        this.expireSeconds = expireSeconds;
    }

    @Override
    public Shop get(Long shopId) {
        String cacheKey = RedisConstants.CACHE_SHOP_KEY + shopId;
        String json = redis.opsForValue().get(cacheKey);

        // 1. 冷启动：缓存不存在，直接回源并写入
        if (json == null) {
            return loadAndCache(shopId, cacheKey);
        }

        // 2. 空值标记，说明商户不存在（防穿透）
        if (StrUtil.isBlank(json)) {
            return null;
        }

        RedisData redisData = JSONUtil.toBean(json, RedisData.class);
        if (redisData.getData() == null) {
            return null;
        }
        Shop shop = JSONUtil.toBean((JSONObject) redisData.getData(), Shop.class);
        LocalDateTime expireAt = redisData.getExpireTime();

        // 3. 未逻辑过期，直接返回
        if (expireAt != null && expireAt.isAfter(LocalDateTime.now())) {
            return shop;
        }

        // 4. 已逻辑过期：异步重建，本次请求先返回旧数据
        rebuildAsync(shopId, cacheKey);
        return shop;
    }

    private Shop loadAndCache(Long shopId, String cacheKey) {
        Shop shop = shopMapper.selectById(shopId);
        if (shop == null) {
            redis.opsForValue().set(cacheKey, "", RedisConstants.CACHE_NULL_TTL, TimeUnit.MINUTES);
            return null;
        }
        writeLogicalExpire(cacheKey, shop);
        return shop;
    }

    /**
     * 异步重建缓存，用互斥锁保证同一时刻只有一个线程回源。
     */
    private void rebuildAsync(Long shopId, String cacheKey) {
        REBUILD_EXECUTOR.submit(() -> {
            RedisMutex mutex = new RedisMutex(RedisConstants.LOCK_SHOP_KEY + shopId, redis);
            if (!mutex.tryLock(REBUILD_LEASE_SECONDS)) {
                return;
            }
            try {
                Shop latest = shopMapper.selectById(shopId);
                if (latest == null) {
                    redis.opsForValue().set(cacheKey, "", RedisConstants.CACHE_NULL_TTL, TimeUnit.MINUTES);
                } else {
                    writeLogicalExpire(cacheKey, latest);
                }
            } catch (Exception e) {
                log.error("商户缓存异步重建失败: shopId={}", shopId, e);
            } finally {
                mutex.unlock();
            }
        });
    }

    private void writeLogicalExpire(String cacheKey, Shop shop) {
        RedisData redisData = new RedisData();
        redisData.setData(shop);
        redisData.setExpireTime(LocalDateTime.now().plusSeconds(expireSeconds));
        redis.opsForValue().set(cacheKey, JSONUtil.toJsonStr(redisData));
    }

    /**
     * 供启动预热或数据修复使用：手动刷新一条商户缓存。
     */
    public void warmUp(Long shopId) {
        String cacheKey = RedisConstants.CACHE_SHOP_KEY + shopId;
        Shop shop = shopMapper.selectById(shopId);
        if (shop == null) {
            redis.opsForValue().set(cacheKey, "", RedisConstants.CACHE_NULL_TTL, TimeUnit.MINUTES);
            return;
        }
        writeLogicalExpire(cacheKey, shop);
    }
}
