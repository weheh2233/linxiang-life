package com.hmdp.mapper;

import com.hmdp.entity.User;
import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Select;

/**
 * <p>
 *  Mapper 接口
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
//@Mapper//启动类加了mapper扫描，所以不用手动加了
public interface UserMapper extends BaseMapper<User> {//继承BaseMapper，这个是mybatis的
    @Select("select * from tb_user where phone = #{phone}")
    User selectByPhone(String phone);


}
