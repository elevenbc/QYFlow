package com.qyflow.engine.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.qyflow.engine.nodes.ModelClient;
import com.qyflow.engine.nodes.OpenAiModelClient;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.data.redis.connection.DefaultMessage;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class ClusterCancellationBusTest {
    private static final String CHANNEL = "qyflow:cancel:v1";
    private static final String TOMBSTONE_PREFIX = CHANNEL + ":run:";

    @Test
    void cancellationPublishedByPeerAbortsBlockedOkHttpStream() throws Exception {
        var transport = new Transport();
        var worker = transport.bus("worker");
        var peer = transport.bus("peer");
        var state = new RunState("active-run", "workflow", 1, "tenant", Map.of());
        var signal = worker.register(state);
        var sent = new CountDownLatch(1);
        var releaseServer = new CountDownLatch(1);
        HttpServer upstream = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        upstream.createContext("/v1/chat/completions", exchange -> {
            try (exchange) {
                exchange.sendResponseHeaders(200, 0);
                exchange.getResponseBody().write("data: {\"choices\":[{\"delta\":{\"content\":\"first\"}}]}\n\n".getBytes(UTF_8));
                exchange.getResponseBody().flush();
                try {
                    releaseServer.await(6, TimeUnit.SECONDS);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
            }
        });
        upstream.start();

        try (var executor = Executors.newSingleThreadExecutor()) {
            try {
                var client = new OpenAiModelClient(new ObjectMapper());
                var request = new ModelClient.Request("openai", "http://127.0.0.1:" + upstream.getAddress().getPort(),
                        "test-key", "test-model", "", "prompt", 0, 0);
                var completion = executor.submit(() -> client.complete(request, state.cancellation(), token -> sent.countDown()));
                assertThat(sent.await(3, TimeUnit.SECONDS)).isTrue();
                assertThat(peer.requestCancel(state.runId())).isTrue();
                assertThatThrownBy(() -> completion.get(2, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class);
                assertThat(state.cancelReason()).isEqualTo(CancelReason.USER_REQUESTED);
            } finally {
                releaseServer.countDown();
            }
        } finally {
            worker.unregister(state.runId(), signal);
            upstream.stop(0);
        }
    }

    @Test
    void tombstoneCoversCancellationBeforeActiveRunRegistration() {
        var transport = new Transport();
        var peer = transport.bus("peer");
        assertThat(peer.requestCancel("early-run")).isTrue();

        var worker = transport.bus("worker");
        var state = new RunState("early-run", "workflow", 1, "tenant", Map.of());
        var signal = worker.register(state);
        try {
            assertThat(state.cancelled()).isFalse();
            worker.checkTombstone(state.runId());
            assertThat(state.cancelled()).isTrue();
            assertThat(state.cancelReason()).isEqualTo(CancelReason.USER_REQUESTED);
        } finally {
            worker.unregister(state.runId(), signal);
        }
    }

    private static final class Transport {
        private final List<MessageListener> subscribers = new ArrayList<>();
        private final Set<String> tombstones = ConcurrentHashMap.newKeySet();
        private final StringRedisTemplate redis = mock(StringRedisTemplate.class);

        @SuppressWarnings("unchecked")
        Transport() {
            ValueOperations<String, String> values = mock(ValueOperations.class);
            when(redis.opsForValue()).thenReturn(values);
            doAnswer(call -> {
                tombstones.add(call.getArgument(0));
                return null;
            }).when(values).set(startsWith(TOMBSTONE_PREFIX), eq("1"), eq(Duration.ofSeconds(300)));
            when(redis.hasKey(anyString())).thenAnswer(call -> tombstones.contains(call.getArgument(0)));
            when(redis.convertAndSend(eq(CHANNEL), anyString())).thenAnswer(call -> {
                String runId = call.getArgument(1);
                assertThat(tombstones).contains(TOMBSTONE_PREFIX + runId);
                var message = new DefaultMessage(CHANNEL.getBytes(UTF_8), runId.getBytes(UTF_8));
                subscribers.forEach(listener -> listener.onMessage(message, null));
                return (long) subscribers.size();
            });
        }

        ClusterCancellationBus bus(String instanceId) {
            var container = mock(RedisMessageListenerContainer.class);
            doAnswer(call -> {
                subscribers.add(call.getArgument(0));
                return null;
            }).when(container).addMessageListener(any(MessageListener.class), eq(new ChannelTopic(CHANNEL)));
            var beans = new StaticListableBeanFactory(Map.of("template", redis, "listeners", container));
            return new ClusterCancellationBus(new ClusterRedisProperties(true), beans.getBeanProvider(StringRedisTemplate.class),
                    beans.getBeanProvider(RedisMessageListenerContainer.class), instanceId);
        }
    }
}
