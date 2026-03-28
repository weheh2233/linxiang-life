package com.hmdp.service.impl;


import cn.hutool.core.util.BooleanUtil;
import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import com.hmdp.dto.Result;
import com.hmdp.entity.Shop;
import com.hmdp.mapper.ShopMapper;
import com.hmdp.service.IShopService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.utils.CacheClient;
import com.hmdp.utils.RedisConstants;
import com.hmdp.utils.RedisData;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import javax.annotation.Resource;
import java.time.LocalDateTime;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Service
public class ShopServiceImpl extends ServiceImpl<ShopMapper, Shop> implements IShopService {

    private final StringRedisTemplate stringRedisTemplate;

    public ShopServiceImpl(StringRedisTemplate stringRedisTemplate) {
        this.stringRedisTemplate = stringRedisTemplate;
    }

    @Resource
    private CacheClient cacheClient;
    public Result queryById(Long id) {
        //防缓存穿透
//        Shop shop=queryWithPassThrough(id);
        //或者用自己写的工具类
//        Shop shop= cacheClient.queryWithPassThrough(RedisConstants.CACHE_SHOP_KEY, id, Shop.class, this::getById, RedisConstants.CACHE_SHOP_TTL, TimeUnit.MINUTES);

        //防缓存击穿（同时防了缓存穿透和雪崩）
        // 用同步锁
        Shop shop=queryByIdWithMutex(id);
        //用逻辑过期（未实现防穿透）
//        Shop shop = queryWithLogicalExpire(id);
    //工具类（这个就是逻辑国企的工具类，但未实现了防缓存穿透）
//        Shop shop=cacheClient
//                .queryWithLogicalExpire(RedisConstants.CACHE_SHOP_KEY, RedisConstants.LOCK_SHOP_KEY, id, Shop.class, this::getById, RedisConstants.CACHE_SHOP_TTL, TimeUnit.MINUTES);

        if (shop==null){
            return Result.fail("店铺不存在");
        }

        return Result.ok(shop);
    }



    private boolean tryLock(String key){
        boolean flag=stringRedisTemplate.opsForValue().setIfAbsent(key, "1", RedisConstants.LOCK_SHOP_TTL, TimeUnit.SECONDS);
        return BooleanUtil.isTrue(flag);
    }
    private void unLock(String key){
        stringRedisTemplate.delete(key);
    }

//    private Shop queryWithPassThrough(Long id) {
//        String key = RedisConstants.CACHE_SHOP_KEY + id;
//        // 1.从redis中查询
//        String redisJson = stringRedisTemplate.opsForValue().get(key);
//        //如果有
//        if (StrUtil.isNotBlank(redisJson)) {
//            Shop shop = JSONUtil.toBean(redisJson, Shop.class);
//            return shop;
//        }else if (redisJson==""){
//            return null;
//        }
//
//        //没有，查询数据库
//        Shop shop=getById(id);
//        //数据库也没
//        if (shop==null){
//            //将空值写入redis里防止缓存击穿
//            stringRedisTemplate.opsForValue().set(key,"",RedisConstants.CACHE_NULL_TTL, TimeUnit.MINUTES);
//            return null;
//        }
//        //数据库有，存到缓存里，并且返回
//        stringRedisTemplate.opsForValue().set(key,JSONUtil.toJsonStr(shop));
//        return  shop;
//    }
    private Shop queryByIdWithMutex(Long id) {
        String key = RedisConstants.CACHE_SHOP_KEY + id;
        // 1.从 redis 中查询
        String redisJson = stringRedisTemplate.opsForValue().get(key);
        //如果有
        if (StrUtil.isNotBlank(redisJson)) {
            Shop shop = JSONUtil.toBean(redisJson, Shop.class);
            return shop;
        }else if (redisJson==""){
            return null;
        }
        //说明没有，那就缓存重建，试图获取锁
        String lockKey = RedisConstants.LOCK_SHOP_KEY + id;
        Shop shop=null;
        try {
            boolean isLock=tryLock(lockKey);
            if (!isLock) {
                //获取锁失败，线程休眠，过一会再问问
                Thread.sleep(50);
                return queryByIdWithMutex(id); // 递归调用
            }
            //Double Check: 获取锁后再次检查缓存
            redisJson = stringRedisTemplate.opsForValue().get(key);
            if (StrUtil.isNotBlank(redisJson)) {
                shop = JSONUtil.toBean(redisJson, Shop.class);
                return shop;
            }
            //没有，查询数据库
          shop = getById(id);
            //数据库也没
            if (shop==null){
                //将空值写入 redis 里防止缓存穿透，并添加随机时间防雪崩
                long randomTTL=RedisConstants.CACHE_NULL_TTL+(long)(Math.random() * 3);
                stringRedisTemplate.opsForValue().set(key,"",randomTTL, TimeUnit.MINUTES);
                return null;
            }
            //数据库有，存到缓存里，并且返回，并添加随机时间防雪崩
            long randomTTL = RedisConstants.CACHE_SHOP_TTL + (long)(Math.random() * 30); // 30-60 分钟随机
            stringRedisTemplate.opsForValue().set(key,JSONUtil.toJsonStr(shop),randomTTL, TimeUnit.MINUTES);
            return  shop;
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        } finally {
            //释放锁
            unLock(lockKey);
        }
    }

    //逻辑过期用
    public void saveShop2Data(Long id,Long expireTime){
        String shopKey = RedisConstants.CACHE_SHOP_KEY + id;
        //1. 从数据库查询店铺数据
        Shop shop = getById(id);

        //2. 封装逻辑过期时间
        RedisData redisData = new RedisData();
        redisData.setData(shop);
        redisData.setExpireTime(LocalDateTime.now().plusSeconds(expireTime));

        //3. 写入redis
        stringRedisTemplate.opsForValue().set(shopKey, JSONUtil.toJsonStr(redisData));

    }
    //注册线程池
    private static final ExecutorService CACHE_REBUILD_EXECUTOR = Executors.newFixedThreadPool(10);

    //解决缓存击穿（逻辑过期）
    public Shop queryWithLogicalExpire(Long id) {

        //1. 查询缓存
        String shopKey = RedisConstants.CACHE_SHOP_KEY + id;
        String shopJson = stringRedisTemplate.opsForValue().get(shopKey);

        //2. 若缓存不存在
        if (StrUtil.isBlank(shopJson)) {
            return null;
        }

        //3. 缓存命中 shopJson反序列化为对象
        RedisData data = JSONUtil.toBean(shopJson, RedisData.class);

        Shop s = JSONUtil.toBean((JSONObject) data.getData(), Shop.class);
        LocalDateTime expireTime = data.getExpireTime();

        //4. 判断缓存是否过期
        if (expireTime.isAfter(LocalDateTime.now())) {
            System.out.println("expireTime: " + expireTime);
            System.out.println("now:"+LocalDateTime.now());
            //4.1 没过期 直接返回
            return s;
        }

        //4.2 过期 需要重建缓存 尝试获取互斥锁
        String lockKey = RedisConstants.LOCK_SHOP_KEY + id;
        boolean isLock = tryLock(lockKey);

        //5. 缓存重建
        //5.1 获取互斥锁
        if (isLock) {
            //5.2 获取锁成功 开启独立线程 缓存重建

            //再次检查缓存是否过期
            //1. 查询缓存
            String shopString = stringRedisTemplate.opsForValue().get(shopKey);

            //2. 若缓存不存在
            if (StrUtil.isBlank(shopString)) {
                return null;
            }

            //3. 缓存命中 shopJson反序列化为对象
            RedisData redisData = JSONUtil.toBean(shopString, RedisData.class);

            Shop shop = JSONUtil.toBean((JSONObject) redisData.getData(), Shop.class);
            LocalDateTime time = redisData.getExpireTime();

            //4. 判断缓存是否过期
            if (time.isAfter(LocalDateTime.now())) {
                //4.1 没过期 直接返回
                return shop;
            }

            //5.2 过期 需要重建缓存
            //5.2.1 开启独立线程 缓存重建
            CACHE_REBUILD_EXECUTOR.submit(() -> {
                try {
                    //5.2.2 重建缓存
                    this.saveShop2Data(id,20L);
                }catch (Exception e){
                    throw new RuntimeException(e);
                }finally {
                    //5.2.3 释放锁
                    unLock(lockKey);
                }
            });
        }

        //5.2 获取锁失败 直接返回过期的商户信息
        return s;
    }


    @Override
    @Transactional
    public Result update(Shop shop) {
    Long id =   shop.getId() ;
    if (id==null){
        return Result.fail("店铺id不能为空");
    }
        //更新数据库
        updateById(shop);
        //删除缓存
        stringRedisTemplate.delete(RedisConstants.CACHE_SHOP_KEY + id);
        return Result.ok();
    }

}
