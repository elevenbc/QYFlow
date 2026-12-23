package com.qyflow.engine.runtime;

import jakarta.annotation.PreDestroy;
import org.springframework.stereotype.Component;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

@Component
public class EngineExecutors implements AutoCloseable {
    public final ThreadPoolExecutor runExecutor, nodeExecutor, timedNodeExecutor, writerExecutor;
    public EngineExecutors(EngineProperties p) {
        runExecutor = pool("run", p.runThreads(), p.runQueue());
        nodeExecutor = pool("node", p.nodeThreads(), p.nodeQueue());
        timedNodeExecutor = pool("attempt", p.timedThreads(), p.timedQueue());
        writerExecutor = pool("writer", p.writerThreads(), p.writerQueue());
    }
    private static ThreadPoolExecutor pool(String name, int threads, int queue) {
        AtomicInteger counter = new AtomicInteger();
        BlockingQueue<Runnable> tasks = queue == 0 ? new SynchronousQueue<>() : new ArrayBlockingQueue<>(queue);
        return new ThreadPoolExecutor(threads, threads, 0, TimeUnit.MILLISECONDS, tasks,
                task -> new Thread(task, "qyflow-" + name + "-" + counter.incrementAndGet()),
                new ThreadPoolExecutor.AbortPolicy());
    }
    public Map<String, Object> overview() {
        return Map.of("run", stats(runExecutor), "node", stats(nodeExecutor),
                "timedNode", stats(timedNodeExecutor), "writer", stats(writerExecutor));
    }
    private static Map<String, Object> stats(ThreadPoolExecutor pool) {
        return Map.of("active", pool.getActiveCount(), "threads", pool.getPoolSize(),
                "maxThreads", pool.getMaximumPoolSize(), "queued", pool.getQueue().size(),
                "queueRemaining", pool.getQueue().remainingCapacity(), "completed", pool.getCompletedTaskCount());
    }
    @PreDestroy
    @Override public void close() {
        List.of(runExecutor, nodeExecutor, timedNodeExecutor, writerExecutor).forEach(ExecutorService::shutdownNow);
    }
}

