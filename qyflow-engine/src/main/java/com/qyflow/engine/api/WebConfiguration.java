package com.qyflow.engine.api;

import com.qyflow.engine.streaming.BoundedSseChannel;
import jakarta.servlet.http.*;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.AsyncHandlerInterceptor;
import org.springframework.web.servlet.config.annotation.*;

@Configuration
public class WebConfiguration implements WebMvcConfigurer {
    @Override public void addCorsMappings(CorsRegistry registry) {
        registry.addMapping("/**").allowedOrigins("http://localhost:5173", "http://localhost:3000")
                .allowedMethods("GET", "POST", "PUT", "DELETE", "OPTIONS").allowedHeaders("*")
                .exposedHeaders("X-Run-Id", "X-Parent-Run-Id", "X-Resumed-From-Checkpoint-Id");
    }

    @Override public void addInterceptors(InterceptorRegistry registry) {
        registry.addInterceptor(new AsyncHandlerInterceptor() {
            @Override public void afterConcurrentHandlingStarted(HttpServletRequest request, HttpServletResponse response, Object handler) {
                // Spring has initialized the emitter. Frames can now drain without its early-send buffer.
                if (request.getAttribute(RunController.CHANNEL_ATTRIBUTE) instanceof BoundedSseChannel channel) channel.enable();
            }
        });
    }
}

