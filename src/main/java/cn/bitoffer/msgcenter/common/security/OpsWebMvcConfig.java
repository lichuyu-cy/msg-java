package cn.bitoffer.msgcenter.common.security;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

/**
 * 注册受控运维写接口的内部令牌鉴权拦截器。
 */
@Configuration
public class OpsWebMvcConfig implements WebMvcConfigurer {

    @Autowired
    private OpsTokenInterceptor opsTokenInterceptor;

    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        registry.addInterceptor(opsTokenInterceptor)
                .addPathPatterns("/msg/**");
    }
}
