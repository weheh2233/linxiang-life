package com.hmdp.service.impl;

import cn.hutool.core.bean.BeanUtil;
import cn.hutool.core.util.StrUtil;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.dto.Result;
import com.hmdp.dto.ScrollResult;
import com.hmdp.dto.UserDTO;
import com.hmdp.entity.Blog;
import com.hmdp.entity.Follow;
import com.hmdp.entity.User;
import com.hmdp.mapper.BlogMapper;
import com.hmdp.service.IBlogService;
import com.hmdp.service.IFollowService;
import com.hmdp.service.IUserService;
import com.hmdp.utils.SystemConstants;
import com.hmdp.utils.UserHolder;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static com.hmdp.utils.RedisConstants.BLOG_LIKED_KEY;
import static com.hmdp.utils.RedisConstants.FEED_KEY;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Service
public class BlogServiceImpl extends ServiceImpl<BlogMapper, Blog> implements IBlogService {

    @Resource
    private IUserService userService;
    @Resource
    private StringRedisTemplate stringRedisTemplate;
    @Resource
    private IBlogService blogService;
    @Resource
    private IFollowService followService;

    @Override
    public Result queryHotBlog(Integer current) {
        // 根据用户查询
        Page<Blog> page = query()
                .orderByDesc("liked")
                .page(new Page<>(current, SystemConstants.MAX_PAGE_SIZE));
        // 获取当前页数据
        List<Blog> records = page.getRecords();
        // 查询用户
        records.forEach(blog -> {
            queryBlogUser(blog);
            isBlogLiked(blog);
        });
        return Result.ok(records);
    }

    @Override
    public Result queryBlogById(Long id) {
       Blog blog =getById(id);
        if(blog==null){
            return Result.fail("笔记不存在");
        }
            queryBlogUser(blog);
        // 查询blog是否被点赞
        isBlogLiked(blog);
        return Result.ok(blog);
    }

    private void isBlogLiked(Blog blog) {
        UserDTO user =UserHolder.getUser();
        if(user==null){
            //未登录，无需查询是否点赞
            return;
        }
        Long userId = user.getId();
        String key=BLOG_LIKED_KEY+blog.getId();
        Double score = stringRedisTemplate.opsForZSet().score(key, userId.toString());
        blog.setIsLike(score != null);
    }

    @Override
    public Result likeBlog(Long id) {
        Long userId=UserHolder.getUser().getId();
        String key=BLOG_LIKED_KEY+id;
        Double score = stringRedisTemplate.opsForZSet().score(key, userId.toString());
        if(score == null){
            //未点赞，数据库赞数加一
            Boolean isSuccess = update().setSql("liked = liked + 1").eq("id",id).update();
            //并加入redis的set集合
           if(isSuccess){
               stringRedisTemplate.opsForZSet().add(key,userId.toString(),System.currentTimeMillis());
           }
        }else {
            //已点赞，点击点赞图标就移除出redis的set集合（集合里存的是给这个帖子点过赞的用户id）
            Boolean isSuccess = update().setSql("liked = liked - 1").eq("id", id).update();
            if (isSuccess) {
                stringRedisTemplate.opsForZSet().remove(key, userId.toString());
            }
        }
            return Result.ok();
    }

    @Override
    public Result queryBlogLikes(Long id) {
        String key=BLOG_LIKED_KEY+id;
        // 查询top5点赞用户
       Set<String> top5=stringRedisTemplate.opsForZSet().range(key, 0, 4);
      if(top5==null||top5.isEmpty()){
        return Result.ok();
      }
        //解析出其中的用户id
      List<Long> ids = top5.stream().map(Long::valueOf).collect(Collectors.toList());
      String idStr= StrUtil.join(",",ids);
      //根据id集合获取用户
        List<UserDTO> userDTOS  = userService.query()
                .in("id",ids).last("order by field(id,"+idStr+")").list()
                .stream()
                .map(user->
                      BeanUtil.copyProperties(user, UserDTO.class)).collect(Collectors.toList()
                );

        return Result.ok(userDTOS);
    }

    @Override
    public Result saveBlog(Blog blog) {
        // 获取登录用户
        UserDTO user = UserHolder.getUser();
        blog.setUserId(user.getId());
        // 保存探店博文
        boolean isSuccess = blogService.save(blog);
        if(!isSuccess){
            return Result.fail("新增笔记失败");
        }
        //保存成功后，查询该笔记博主的所有粉丝
        List<Follow> follows = followService.query().eq("follow_user_id", user.getId()).list();
        for (Follow follow : follows) {
            //获取粉丝id
            Long userId = follow.getUserId();
            //向粉丝的收件箱中添加笔记，通过(feed)推模式向粉丝推送信息
            String key =FEED_KEY + userId;
            stringRedisTemplate.opsForZSet().add(key,blog.getId().toString(),System.currentTimeMillis());
        }
        return Result.ok(blog.getId());
    }

    @Override
    public Result queryBlogOfFollow(Long max, Integer offset) {
        //获取用户
        Long userId=UserHolder.getUser().getId();
        //查收件箱
        String key =FEED_KEY + userId;

        Set<ZSetOperations.TypedTuple<String>> typedTuples = stringRedisTemplate.opsForZSet().reverseRangeByScoreWithScores(key, 0, max, offset, 2);
        if(typedTuples == null|| typedTuples.isEmpty()){
            return Result.ok();
        }
        //解析数据：blogId、minTime（时间戳）、offset（与上次查询最小分数值一样的个数，作为本次查的偏移量）
        List<Long> ids=new ArrayList<>(typedTuples.size());//直接指定集合大小
        long minTime= 0 ;//初始化时间戳为0
        int os = 1; //初始化偏移量为1
        for(ZSetOperations.TypedTuple<String> tuple : typedTuples){
           ids.add(Long.valueOf(tuple.getValue()));
        //查时间戳
           long time = tuple.getScore().longValue();
           //本次时间是否是最小时间戳
           if(time == minTime){
               os++;  //如果是的话，查找本次查询里与最小分数值一样的个数，下一次查询里作为offset用
           }else {
               minTime =time;
               //等该次查询走到最后一定是最后一个数据，最小时间戳
               os=1;
           }
        }
        //2.根据id查询blog
        String idStr =StrUtil.join(",",ids);
        List<Blog> blogs = query()
                    .in("id",ids).last("order by field(id,"+idStr+")").list();

        blogs.forEach(blog -> {
            queryBlogUser(blog);
            isBlogLiked(blog);
        });


        //封装并返回
        return Result.ok(ScrollResult.builder()
                .list(blogs)
                .minTime(minTime)
                .offset(os)
                .build());
    }

    private void queryBlogUser(Blog blog){
        Long userId = blog.getUserId();
        User user = userService.getById(userId);
        blog.setName(user.getNickName());
        blog.setIcon(user.getIcon());
    }


}
