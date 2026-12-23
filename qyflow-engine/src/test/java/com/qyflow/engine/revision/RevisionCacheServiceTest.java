package com.qyflow.engine.revision;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.qyflow.engine.graph.GraphCompiler;
import com.qyflow.engine.graph.WorkflowSpec;
import com.qyflow.engine.runtime.ClusterRedisProperties;
import com.qyflow.engine.storage.DemoWorkflows;
import com.qyflow.engine.storage.JsonCodec;
import com.qyflow.engine.storage.WorkflowRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.core.io.ClassPathResource;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class RevisionCacheServiceTest {
    private final WorkflowSpec workflow = DemoWorkflows.research();
    private final JsonCodec codec = new JsonCodec(new ObjectMapper());
    private final GraphCompiler compiler = new GraphCompiler();
    private final String dsl = codec.write(workflow);
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final WorkflowRepository repository = mock(WorkflowRepository.class);

    @Test
    void l1UsesUtf8ByteWeightAndRecordsHitsAndMisses() {
        int bytes = dsl.getBytes(UTF_8).length;
        assertThat(bytes).isGreaterThan(dsl.length());
        stub(workflow.id(), dsl);
        var cache = cache(properties(true, bytes, false), repository, null, null);
        cache.resolve(workflow.id(), null, CacheMode.DEFAULT);
        assertThat(cache.overview().l1Bytes()).isEqualTo(bytes);
        assertThat(cache.resolve(workflow.id(), null, CacheMode.DEFAULT).l1Hit()).isTrue();
        assertThat(lookupCount("l1", "miss")).isEqualTo(1);
        assertThat(lookupCount("l1", "hit")).isEqualTo(1);
        verify(repository, times(1)).revisionJson(workflow.id(), 1);

        stub("other", dsl);
        cache.resolve("other", null, CacheMode.DEFAULT);
        assertThat(cache.overview().l1Bytes()).isEqualTo(bytes);
    }

    @Test
    void directDbAndDisabledCacheAlwaysMeasureAllThreeStages() {
        stub(workflow.id(), dsl);
        var direct = cache(properties(true, 64_000, false), repository, null, null);
        var disabled = cache(properties(false, 64_000, false), repository, null, null);
        direct.resolve(workflow.id(), null, CacheMode.DIRECT_DB);
        direct.resolve(workflow.id(), null, CacheMode.DIRECT_DB);
        disabled.resolve(workflow.id(), null, CacheMode.L1_L2);
        disabled.resolve(workflow.id(), null, CacheMode.L1_ONLY);

        verify(repository, times(4)).revisionJson(workflow.id(), 1);
        for (String stage : new String[]{"metadata", "origin", "deserialize"}) {
            assertThat(meters.get("qyflow.dsl." + stage).timer().count()).isEqualTo(4);
        }
        assertThat(lookupCount("l1", "hit")).isZero();
        assertThat(lookupCount("l1", "miss")).isZero();
        assertThat(direct.overview().l1Bytes()).isZero();
    }

    @Test
    void coalescesSixteenConcurrentMissesIntoOneOriginLoad() throws Exception {
        stub(workflow.id(), dsl);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        when(repository.revisionJson(workflow.id(), 1)).thenAnswer(invocation -> {
            entered.countDown();
            assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
            return dsl;
        });
        var cache = cache(properties(true, 64_000, false), repository, null, null);
        try (var threads = Executors.newFixedThreadPool(16)) {
            var results = new ArrayList<Future<RevisionCacheService.Resolution>>();
            try {
                for (int i = 0; i < 16; i++) {
                    results.add(threads.submit(() -> cache.resolve(workflow.id(), null, CacheMode.L1_ONLY)));
                }
                assertThat(entered.await(3, TimeUnit.SECONDS)).isTrue();
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                while (cache.overview().coalescedCount() < 15 && System.nanoTime() < deadline) Thread.sleep(5);
                assertThat(cache.overview().coalescedCount()).isEqualTo(15);
            } finally {
                release.countDown();
            }
            for (var result : results) assertThat(result.get(3, TimeUnit.SECONDS).revision()).isEqualTo(1);
        }
        assertThat(cache.overview().originLoads()).isEqualTo(1);
        verify(repository, times(1)).revisionJson(workflow.id(), 1);
    }

    @Test
    @SuppressWarnings("unchecked")
    void l2HitsAndRedisErrorsFallBackToOrigin() {
        stub(workflow.id(), dsl);
        var redis = mock(StringRedisTemplate.class);
        ValueOperations<String, String> values = mock(ValueOperations.class);
        when(redis.opsForValue()).thenReturn(values);
        String key = "qyflow:dsl:v1:" + workflow.id() + ":1";
        when(values.get(key)).thenReturn(dsl).thenThrow(new RedisConnectionFailureException("offline"));
        var cache = cache(properties(true, 64_000, true), repository, redis, mock(RedisMessageListenerContainer.class));

        assertThat(cache.resolve(workflow.id(), null, CacheMode.L1_L2).originReads()).isZero();
        cache.evictLocal(workflow.id(), 1);
        assertThat(cache.resolve(workflow.id(), null, CacheMode.L1_L2).originReads()).isEqualTo(1);
        assertThat(lookupCount("l2", "hit")).isEqualTo(1);
        assertThat(lookupCount("l2", "miss")).isEqualTo(1);
        assertThat(meters.get("qyflow.dsl.cache.l2.errors").counter().count()).isEqualTo(1);
        verify(values).set(eq(key), eq(dsl), eq(Duration.ofSeconds(1800)));
    }

    @Test
    void workflowChangesInvalidateOnlyAfterCommit() {
        var dataSource = new DriverManagerDataSource("jdbc:h2:mem:" + UUID.randomUUID()
                + ";MODE=MySQL;DB_CLOSE_DELAY=-1;DATABASE_TO_LOWER=TRUE", "sa", "");
        new ResourceDatabasePopulator(new ClassPathResource("schema-h2.sql")).execute(dataSource);
        var jdbc = new JdbcTemplate(dataSource);
        var transactions = new DataSourceTransactionManager(dataSource);
        try (var context = new AnnotationConfigApplicationContext()) {
            context.register(TransactionEvents.class);
            context.registerBean(DataSourceTransactionManager.class, () -> transactions);
            context.registerBean(WorkflowRepository.class, () -> new WorkflowRepository(jdbc, codec, compiler, context));
            context.registerBean(RevisionCacheService.class, () ->
                    cache(properties(true, 64_000, false), context.getBean(WorkflowRepository.class), null, null));
            context.refresh();
            var workflows = context.getBean(WorkflowRepository.class);
            var cache = context.getBean(RevisionCacheService.class);
            workflows.save(workflow);
            workflows.publish(workflow.id());
            cache.resolve(workflow.id(), null, CacheMode.DEFAULT);
            var tx = new TransactionTemplate(transactions);

            tx.executeWithoutResult(status -> {
                workflows.save(workflow);
                assertThat(cache.resolve(workflow.id(), 1, CacheMode.DEFAULT).l1Hit()).isTrue();
                status.setRollbackOnly();
            });
            assertThat(cache.resolve(workflow.id(), 1, CacheMode.DEFAULT).l1Hit()).isTrue();

            tx.executeWithoutResult(status -> {
                workflows.save(workflow);
                assertThat(cache.resolve(workflow.id(), 1, CacheMode.DEFAULT).l1Hit()).isTrue();
            });
            assertThat(cache.resolve(workflow.id(), 1, CacheMode.DEFAULT).l1Hit()).isFalse();

            workflows.publish(workflow.id());
            assertThat(cache.resolve(workflow.id(), 1, CacheMode.DEFAULT).l1Hit()).isFalse();
            cache.resolve(workflow.id(), 2, CacheMode.DEFAULT);
            workflows.delete(workflow.id());
            assertThat(cache.overview().l1Bytes()).isZero();
            workflows.save(workflow);
            workflows.publish(workflow.id());
            assertThat(cache.resolve(workflow.id(), 1, CacheMode.DEFAULT).l1Hit()).isFalse();
        } finally {
            jdbc.execute("SHUTDOWN");
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableTransactionManagement
    static class TransactionEvents {}

    private void stub(String id, String json) {
        when(repository.publishedRevision(id)).thenReturn(1);
        when(repository.revisionJson(id, 1)).thenReturn(json);
    }

    private double lookupCount(String layer, String result) {
        return meters.get("qyflow.dsl.cache.lookup").tags("layer", layer, "result", result).counter().count();
    }

    private static CacheProperties properties(boolean enabled, long maxBytes, boolean l2Enabled) {
        return new CacheProperties(enabled, true, maxBytes, 60, l2Enabled, 1800, 0, 8);
    }

    private RevisionCacheService cache(CacheProperties properties, WorkflowRepository workflows, StringRedisTemplate redis,
                                       RedisMessageListenerContainer listeners) {
        return new RevisionCacheService(properties, workflows, codec, compiler, new ClusterRedisProperties(redis != null),
                provider(StringRedisTemplate.class, redis), provider(RedisMessageListenerContainer.class, listeners), meters);
    }

    private static <T> ObjectProvider<T> provider(Class<T> type, T bean) {
        var factory = new StaticListableBeanFactory(bean == null ? Map.of() : Map.of("bean", bean));
        return factory.getBeanProvider(type);
    }
}
