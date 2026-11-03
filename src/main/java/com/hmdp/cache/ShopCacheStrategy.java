package com.hmdp.cache;

import com.hmdp.entity.Shop;

/**
 * 商户缓存读取策略。
 *
 * <p>项目中保留了两套应对缓存击穿的方案，通过配置项 {@code hmdp.cache.strategy} 切换：
 * <ul>
 *     <li>{@code mutex}：互斥锁重建。只有一个线程回源数据库，其余线程短暂等待后读缓存，
 *         保证同一时刻只有一次数据库查询，代价是重建期间响应变慢。</li>
 *     <li>{@code logical}：逻辑过期 + 异步重建。数据过期后仍先返回旧值，由后台线程刷新，
 *         保证高并发下接口响应稳定，代价是短时间内可能读到旧数据。</li>
 * </ul>
 *
 * <p>两种实现都内置了缓存穿透（空值缓存）与缓存雪崩（随机 TTL）的兜底处理。</p>
 */
public interface ShopCacheStrategy {

    /**
     * 查询商户，优先读取缓存。
     *
     * @param shopId 商户 id
     * @return 商户信息；商户不存在时返回 {@code null}（此时已写入空值缓存）
     */
    Shop get(Long shopId);
}
