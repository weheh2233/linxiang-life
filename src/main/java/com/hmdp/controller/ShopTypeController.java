package com.hmdp.controller;


import cn.hutool.json.JSONUtil;
import com.hmdp.dto.Result;
import com.hmdp.entity.ShopType;
import com.hmdp.service.IShopTypeService;
import com.hmdp.utils.RedisConstants;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import javax.annotation.Resource;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/**
 * <p>
 * 前端控制器
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@RestController
@RequestMapping("/shop-type")
public class ShopTypeController {
    @Resource
    private IShopTypeService typeService;

    @Resource
    private StringRedisTemplate stringRedisTemplate;
    @GetMapping("list")
    public Result queryTypeList() {
    String key = RedisConstants.CACHE_SHOP_TYPE_KEY;
    List<String> jsonList = stringRedisTemplate.opsForList().range(key, 0, -1);//获取缓存

//缓存不为空，用stream流把string类型的list转为泛型为shoptype的
    List<ShopType> shopTypeList =new ArrayList<>();
        if(jsonList!=null&&!jsonList.isEmpty()){
        shopTypeList=jsonList.stream()
            .map(json-> JSONUtil.toBean(json,ShopType.class))
            .collect(Collectors.toList());
    return Result.ok(shopTypeList);
}
    //为空，正常查数据库
        shopTypeList = typeService
                .query().orderByAsc("sort").list();
        //写回redis
        List<String> cacheList = shopTypeList.stream()
                .map(JSONUtil::toJsonStr)
                .collect(Collectors.toList());
        stringRedisTemplate.opsForList().rightPushAll(key,cacheList);
        return Result.ok(shopTypeList);
    }
}
