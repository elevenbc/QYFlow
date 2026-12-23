package com.qyflow.engine.runtime;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import static java.nio.charset.StandardCharsets.UTF_8;

@Component
public class ClusterCancellationBus {
    private static final Logger log = LoggerFactory.getLogger(ClusterCancellationBus.class);
    private static final String CHANNEL = "qyflow:cancel:v1";
    private static final Duration TOMBSTONE_TTL = Duration.ofSeconds(300);
    private final ConcurrentHashMap<String, Cancellation> active = new ConcurrentHashMap<>();
    private final StringRedisTemplate redis;
    private final String instanceId;

    public ClusterCancellationBus(ClusterRedisProperties properties, ObjectProvider<StringRedisTemplate> redis,
                                  ObjectProvider<RedisMessageListenerContainer> listeners,
                                  @Value("${qyflow.instance-id:}") String instanceId) {
        this.redis = properties.enabled() ? redis.getObject() : null;
        this.instanceId = instanceId.isBlank() ? UUID.randomUUID().toString() : instanceId;
        if (this.redis != null) {
            listeners.getObject().addMessageListener((message, pattern) ->
                    cancelLocal(new String(message.getBody(), UTF_8)), new ChannelTopic(CHANNEL));
        }
    }

    Cancellation register(RunState state) {
        Cancellation signal = new Cancellation();
        signal.onCancel(() -> state.cancel(CancelReason.USER_REQUESTED));
        active.put(state.runId(), signal);
        return signal;
    }

    void unregister(String runId, Cancellation signal) {
        active.remove(runId, signal);
    }

    public boolean requestCancel(String runId) {
        boolean local = cancelLocal(runId);
        if (redis == null) return local;
        try {
            redis.opsForValue().set(tombstone(runId), "1", TOMBSTONE_TTL);
            redis.convertAndSend(CHANNEL, runId);
            return true;
        } catch (DataAccessException ex) {
            if (!local) throw new IllegalStateException("Cluster cancellation unavailable", ex);
            log.warn("Could not broadcast cancellation for run {}", runId, ex);
            return true;
        }
    }

    void checkTombstone(String runId) {
        if (redis == null) return;
        try {
            if (Boolean.TRUE.equals(redis.hasKey(tombstone(runId)))) cancelLocal(runId);
        } catch (DataAccessException ex) {
            log.debug("Could not check cluster cancellation for run {}", runId, ex);
        }
    }

    private boolean cancelLocal(String runId) {
        Cancellation signal = active.get(runId);
        return signal != null && signal.cancel();
    }

    private static String tombstone(String runId) { return CHANNEL + ":run:" + runId; }

    public boolean redisEnabled() { return redis != null; }
    public String instanceId() { return instanceId; }
}
