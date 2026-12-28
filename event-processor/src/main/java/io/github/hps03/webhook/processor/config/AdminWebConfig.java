package io.github.hps03.webhook.processor.config;

import io.github.hps03.webhook.processor.exception.AdminUnauthorizedException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.HandlerInterceptor;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

/**
 * Replay changes money state, so /admin/** must not be open. A shared token keeps the demo
 * simple; production would use OAuth2 / mTLS with per-operator identity and an audit log.
 */
@Configuration
public class AdminWebConfig implements WebMvcConfigurer {

    static final String HEADER = "X-Admin-Token";

    private final ProcessorProperties properties;

    public AdminWebConfig(ProcessorProperties properties) {
        this.properties = properties;
    }

    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        registry.addInterceptor(new HandlerInterceptor() {
            @Override
            public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
                String provided = request.getHeader(HEADER);
                byte[] expected = properties.admin().token().getBytes(StandardCharsets.UTF_8);
                // Constant-time comparison, same reason as for webhook signatures.
                if (provided == null || !MessageDigest.isEqual(expected, provided.getBytes(StandardCharsets.UTF_8))) {
                    throw new AdminUnauthorizedException();
                }
                return true;
            }
        }).addPathPatterns("/admin/**");
    }
}
