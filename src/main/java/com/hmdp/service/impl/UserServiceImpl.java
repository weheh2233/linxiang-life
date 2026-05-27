package com.hmdp.service.impl;

import cn.hutool.core.bean.BeanUtil;
import cn.hutool.core.bean.copier.CopyOptions;
import cn.hutool.core.lang.UUID;
import cn.hutool.core.util.RandomUtil;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.dto.LoginFormDTO;
import com.hmdp.dto.Result;
import com.hmdp.dto.UserDTO;
import com.hmdp.entity.User;
import com.hmdp.mapper.UserMapper;
import com.hmdp.service.IUserService;
import com.hmdp.utils.RedisConstants;
import com.hmdp.utils.RegexUtils;
import com.hmdp.utils.SystemConstants;
import com.hmdp.utils.UserHolder;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.connection.BitFieldSubCommands;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import javax.servlet.http.HttpSession;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;


/**
 * <p>
 * 服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Service
@Slf4j
public class UserServiceImpl extends ServiceImpl<UserMapper, User> implements IUserService {

    @Resource
    private StringRedisTemplate stringRedisTemplate;
    @Resource
    private UserMapper userMapper;
    @Override
    public Result sendCode(String phone, HttpSession session) {
        //校验手机号
    if(RegexUtils.isPhoneInvalid(phone)){
        //格式错误则返回错误信息
        return Result.fail("手机号格式错误");
    }
    //格式符合
     //生成验证码
     String code=RandomUtil.randomNumbers(6);
        //验证码保存在Redis中
        stringRedisTemplate.opsForValue().set(RedisConstants.LOGIN_CODE_KEY + phone, code, RedisConstants.LOGIN_CODE_TTL, TimeUnit.MINUTES);


    log.debug("发送验证码成功，验证码：{}",code);
    return Result.ok();
    }

    @Override
    public Result login(LoginFormDTO loginForm, HttpSession session) {
        //检验手机号
        String phone = loginForm.getPhone();
        if(RegexUtils.isPhoneInvalid(phone)){
            return Result.fail("手机号格式错误");
        }
        //校验验证码
        String CacheCode =  stringRedisTemplate.opsForValue().get(RedisConstants.LOGIN_CODE_KEY + phone);
        String code = loginForm.getCode();
        //不一致报错
         if(CacheCode==null||!CacheCode.equals(code)){
            return Result.fail("验证码错误");
        }
             //一致，根据手机号查询用户

        //mybatis plus自带的单表查询
//下面这个是mybatis plus提供的，等同于 select * from user where phone=phone;   userMapper.selectByPhone(phone);
        User user =query().eq("phone", phone).one();
        //判断用户是否存在
        if(user==null){
        //不存在则创建用户并返回用户信息
            log.debug("用户不存在，开始创建用户");
            user=createUserWithPhone(phone);
        }

        //保存用户信息到Redis中
        String token = UUID.randomUUID().toString(true);

        UserDTO userDTO = BeanUtil.copyProperties(user, UserDTO.class);
        Map<String,Object> userMap = BeanUtil.beanToMap(
                userDTO,
                new HashMap<>(),
                CopyOptions.create()
                        .setIgnoreNullValue(true)
                        .setFieldValueEditor((fieldName, fieldValue) -> fieldValue == null ? "" : fieldValue.toString())
        );

        String tokenKey = RedisConstants.LOGIN_USER_KEY + token;
        stringRedisTemplate.opsForHash().putAll(tokenKey,userMap);
        stringRedisTemplate.expire(tokenKey,RedisConstants.LOGIN_USER_TTL, TimeUnit.MINUTES);
        return Result.ok(token);
    }

    @Override
    public Result sign() {
        Long userId = UserHolder.getUser().getId();
        String date = LocalDateTime.now().format(DateTimeFormatter.ofPattern(":yyyyMM"));
        String key = RedisConstants.USER_SIGN_KEY + userId + date;
        int dayOfMonth = LocalDateTime.now().getDayOfMonth();   //获取今天是本月的第几天
       //写入redis，存成BitMap格式
        stringRedisTemplate.opsForValue().setBit(key, dayOfMonth - 1, true);



        return Result.ok();

    }

    /**
     * 统计用户连续签到次数
     * @return
     */
    @Override
    public Result signCount() {
        Long userId = UserHolder.getUser().getId();
        String date = LocalDateTime.now().format(DateTimeFormatter.ofPattern(":yyyyMM"));
        String key = RedisConstants.USER_SIGN_KEY + userId + date;
        int dayOfMonth = LocalDateTime.now().getDayOfMonth();

        List<Long> result=stringRedisTemplate.opsForValue().bitField(key,
                BitFieldSubCommands.create()
                        .get(BitFieldSubCommands.BitFieldType.unsigned(dayOfMonth)).valueAt(0)
        );
        if(result==null||result.isEmpty()){
            return Result.ok(0);//没有任何签到结果
        }
        /*
        * 为什么是 List？
因为 Redis 的 BITFIELD 命令可以一次性执行多个操作，比如：
        * // 可以同时执行多个 GET/SET 操作
                 BitFieldSubCommands.create()
                .get(unsigned(5)).valueAt(0)    // 第1个操作
                .get(unsigned(3)).valueAt(10)   // 第2个操作
                .set(unsigned(1)).valueAt(20).to(1)  // 第3个操作
* 本次代码只执行了一个 GET 操作， result List 中只有一个元素，就是索引为 0 的那个值。
        *
        * */
        Long num = result.get(0);
        int count = 0;
        while (true) {
            if((num & 1)==0){
                //若为0则未签到
                break;
            }else{
                //不为零是已签到，计数器加一
                count++;
            }
            num >>>= 1;//通过右移从今天往前 查连续签到的次数
        }

        return Result.ok(count);
    }



    private User createUserWithPhone(String phone) {
        User user = new User();
        user.setPhone(phone);
        user.setNickName(SystemConstants.USER_NICK_NAME_PREFIX + RandomUtil.randomString(10));
        log.debug("准备保存用户到数据库：phone={}, nickName={}", phone, user.getNickName());
        save(user);
        return user;
    }
}
