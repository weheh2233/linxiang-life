package com.hmdp.interceptor;

import com.hmdp.utils.UserHolder;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;

import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

@Component
public class LoginInterceptor implements HandlerInterceptor {

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) throws Exception {
//看threadlocal里有没有用户信息就行
        if(UserHolder.getUser()==null){
            response.setStatus(401);
            return false;
        }

        // 7.放行
        return true;
    }
}