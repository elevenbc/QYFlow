package com.qyflow.engine.runtime;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.ApplicationListener;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(prefix = "qyflow.redis", name = "enabled", havingValue = "true")
class ClusterRedisConfiguration {
    @Bean
    RedisMessageListenerContainer clusterRedisListeners(RedisConnectionFactory connections) {
        var listeners = new RedisMessageListenerContainer() {
            @Override public boolean isAutoStartup() { return false; }
        };
        listeners.setConnectionFactory(connections);
        listeners.setMaxSubscriptionRegistrationWaitingTime(2000);
        return listeners;
    }

    @Bean
    ListenerStartup clusterRedisListenerStartup(RedisMessageListenerContainer listeners) {
        return new ListenerStartup(listeners);
    }

    static final class ListenerStartup implements ApplicationListener<ApplicationReadyEvent>, AutoCloseable {
        private static final Logger log = LoggerFactory.getLogger(ListenerStartup.class);
        private final RedisMessageListenerContainer listeners;
        private final ScheduledExecutorService retry = Executors.newSingleThreadScheduledExecutor(task -> {
            Thread thread = new Thread(task, "qyflow-redis-listener-startup");
            thread.setDaemon(true);
            return thread;
        });

        ListenerStartup(RedisMessageListenerContainer listeners) { this.listeners = listeners; }

        @Override
        public void onApplicationEvent(ApplicationReadyEvent event) {
            retry.scheduleWithFixedDelay(this::start, 0, 5, TimeUnit.SECONDS);
        }

        private void start() {
            try {
                listeners.start();
                // Once subscribed, the container handles reconnects itself.
                retry.shutdown();
            } catch (RuntimeException ex) {
                listeners.stop();
                log.warn("Redis subscriptions unavailable. Retrying in 5 seconds: {}", ex.toString());
            }
        }

        @Override
        public void close() { retry.shutdownNow(); }
    }
}
