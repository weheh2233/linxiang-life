package com.hmdp.utils;

import cn.hutool.core.util.BooleanUtil;
import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import com.hmdp.entity.Shop;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import javax.annotation.Resource;
import java.time.LocalDateTime;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

@Slf4j
@Component
public class CacheClient {
    @Resource
    private final StringRedisTemplate stringRedisTemplate;

    public CacheClient(StringRedisTemplate stringRedisTemplate) {
        this.stringRedisTemplate = stringRedisTemplate;
    }
    public void set(String key, Object value, Long time, TimeUnit unit) {
        stringRedisTemplate.opsForValue().set(key, JSONUtil.toJsonStr(value), time, unit);

    }
    public void setWithLogicalExpire(String key, Object value, Long time, TimeUnit unit) {
        RedisData redisData = new RedisData();
        redisData.setData(value);
        redisData.setExpireTime(LocalDateTime.now().plusSeconds(unit.toSeconds(time)));
        stringRedisTemplate.opsForValue().set(key, JSONUtil.toJsonStr(redisData));
    }


    public <R,ID> R queryWithPassThrough(String keyPrefix, ID id, Class<R> type, Function<ID,R> dbFallback,Long time, TimeUnit unit) {
        String key = keyPrefix + id;
        // 1.从redis中查询
        String redisJson = stringRedisTemplate.opsForValue().get(key);
        //如果有
        if (StrUtil.isNotBlank(redisJson)) {
           return JSONUtil.toBean(redisJson, type);

        }else if (redisJson==""){
            return null;
        }

        //没有，查询数据库
        R r=dbFallback.apply(id);
        //数据库也没
        if (r==null){
            //将空值写入 redis 里防止缓存穿透，并添加随机时间防雪崩
            long randomTTL=RedisConstants.CACHE_NULL_TTL+(long)(Math.random() * 3);
            stringRedisTemplate.opsForValue().set(key,"",randomTTL, TimeUnit.MINUTES);
            return null;
        }
        //数据库有，存到缓存里，并且返回，并添加随机时间防雪崩
        long randomTTL = time + (long)(Math.random() * 30); // 30-60 分钟随机
        this.set(key, r, randomTTL, unit);
        return  r;
    }






    private boolean tryLock(String key){
        boolean flag=stringRedisTemplate.opsForValue().setIfAbsent(key, "1", RedisConstants.LOCK_SHOP_TTL, TimeUnit.SECONDS);
        return BooleanUtil.isTrue(flag);
    }
    private void unLock(String key){
        stringRedisTemplate.delete(key);
    }

    private static final ExecutorService CACHE_REBUILD_EXECUTOR = Executors.newFixedThreadPool(10);

    //解决缓存击穿（逻辑过期）
    public <R,ID> R queryWithLogicalExpire(String keyPrefix, String lockKey,ID id, Class<R> type, Function<ID,R> dbFallback,Long time, TimeUnit unit) {

        //1. 查询缓存
        String Key = keyPrefix + id;
        String redisJson = stringRedisTemplate.opsForValue().get(Key);

        //2. 若缓存不存在
        if (StrUtil.isBlank(redisJson)) {
            return null;
        }

        //3. 缓存命中 shopJson反序列化为对象
        RedisData data = JSONUtil.toBean(redisJson, RedisData.class);

        R r = JSONUtil.toBean((JSONObject) data.getData(), type);
        LocalDateTime expireTime = data.getExpireTime();

        //4. 判断缓存是否过期
        if (expireTime.isAfter(LocalDateTime.now())) {
            //4.1 没过期 直接返回
            return r;
        }

        //4.2 过期 需要重建缓存 尝试获取互斥锁
        String lockKey1 = lockKey + id;
        boolean isLock = tryLock(lockKey1);

        //5. 缓存重建
        //5.1 获取互斥锁
        if (isLock) {
            //5.2 获取锁成功 开启独立线程 缓存重建
            CACHE_REBUILD_EXECUTOR.submit(() -> {
                try {
                    //5.2.2 查数据库
                    R r1 = dbFallback.apply(id);
                    this.setWithLogicalExpire(Key, r1, time, unit);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                } finally {
                    //5.2.3 释放锁
                    unLock(lockKey1);
                }
            });
        }
        //5.2 获取锁失败 直接返回过期的信息
        return r;

    }
}

