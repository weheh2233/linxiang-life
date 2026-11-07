package com.hmdp.config;

import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.redisson.config.Config;
import org.redisson.config.SentinelServersConfig;
import org.redisson.config.SingleServerConfig;
import org.springframework.boot.autoconfigure.data.redis.RedisProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.util.StringUtils;

import java.util.List;

/**
 * Redisson 配置。
 *
 * <p>地址与密码全部来自 {@code spring.redis.*}，并根据是否配置了 sentinel 自动切换模式：</p>
 * <ul>
 *     <li>未配置 sentinel：单机模式</li>
 *     <li>配置了 {@code spring.redis.sentinel.master}：哨兵模式，Redisson 会自己向哨兵询问当前主库</li>
 * </ul>
 *
 * <p>注意：Spring Data Redis（Lettuce）那边只要改配置即可，但 Redisson 有自己的配置对象，
 * 必须显式区分 `useSingleServer` / `useSentinelServers`，否则会一直连最初写死的那台。</p>
 */
@Configuration
public class RedissonConfig {

    @Bean(destroyMethod = "shutdown")
    public RedissonClient redissonClient(RedisProperties redisProperties) {
        Config config = new Config();
        RedisProperties.Sentinel sentinel = redisProperties.getSentinel();

        if (sentinel != null && StringUtils.hasText(sentinel.getMaster())) {
            List<String> nodes = sentinel.getNodes();
            String[] addresses = nodes.stream()
                    .map(node -> "redis://" + node)
                    .toArray(String[]::new);

            SentinelServersConfig sentinelConfig = config.useSentinelServers()
                    .setMasterName(sentinel.getMaster())
                    .addSentinelAddress(addresses)
                    .setDatabase(redisProperties.getDatabase());
            if (StringUtils.hasText(redisProperties.getPassword())) {
                sentinelConfig.setPassword(redisProperties.getPassword());
            }
        } else {
            SingleServerConfig single = config.useSingleServer()
                    .setAddress("redis://" + redisProperties.getHost() + ":" + redisProperties.getPort())
                    .setDatabase(redisProperties.getDatabase());
            if (StringUtils.hasText(redisProperties.getPassword())) {
                single.setPassword(redisProperties.getPassword());
            }
        }

        return Redisson.create(config);
    }
}
