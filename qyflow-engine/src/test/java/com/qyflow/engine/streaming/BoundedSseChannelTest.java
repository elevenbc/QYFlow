package com.qyflow.engine.streaming;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.qyflow.engine.runtime.CancelReason;
import org.junit.jupiter.api.Test;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static org.assertj.core.api.Assertions.*;

class BoundedSseChannelTest {
    private static RunEvent frame(long seq, String text) {
        return new RunEvent(seq, "run", "node_token", "node", Map.of("delta", text), 0);
    }

    private static class WriterProbe implements BoundedSseChannel.Writer {
        final List<Long> sequences = new CopyOnWriteArrayList<>();
        final AtomicInteger inside = new AtomicInteger(), maximum = new AtomicInteger();
        final CountDownLatch completed = new CountDownLatch(1), disconnected = new CountDownLatch(1);
        public void send(RunEvent event, String json) {
            maximum.accumulateAndGet(inside.incrementAndGet(), Math::max);
            sequences.add(event.seq());
            inside.decrementAndGet();
        }
        public void complete() { completed.countDown(); }
        public void disconnect() { disconnected.countDown(); }
    }

    @Test void singleWriterPreservesSequencesAcrossBatchesWithConcurrentProducers() throws Exception {
        try (ExecutorService writers = Executors.newFixedThreadPool(4); ExecutorService producers = Executors.newFixedThreadPool(4)) {
            WriterProbe writer = new WriterProbe();
            BoundedSseChannel channel = new BoundedSseChannel(new ObjectMapper(), writers, writer, 512, 4194304,
                    reason -> { throw new AssertionError(reason); });
            RunEvents events = new RunEvents("run", channel);
            List<Future<?>> tasks = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                tasks.add(producers.submit(() -> {
                    for (int n = 0; n < 50; n++) events.emit("node_token", "n", Map.of("delta", "流"));
                }));
            }
            for (Future<?> task : tasks) task.get(2, TimeUnit.SECONDS);
            channel.finish();
            assertThat(writer.completed.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(writer.sequences).containsExactlyElementsOf(java.util.stream.LongStream.rangeClosed(1, 200).boxed().toList());
            assertThat(writer.maximum).hasValue(1);
        }
    }

    @Test void frameOverflowDisconnectsEvenWhileWriterStalled() throws Exception {
        Deque<Runnable> tasks = new ArrayDeque<>();
        WriterProbe writer = new WriterProbe();
        AtomicReference<CancelReason> reason = new AtomicReference<>();
        BoundedSseChannel channel = new BoundedSseChannel(new ObjectMapper(), tasks::add, writer, 2, 10000, reason::set);
        channel.accept(frame(1, "first"));
        channel.accept(frame(2, "second"));
        assertThat(tasks).hasSize(1);
        channel.accept(frame(3, "third"));
        assertThat(channel.isBroken()).isTrue();
        assertThat(writer.disconnected.await(1, TimeUnit.SECONDS)).isTrue();
        assertThat(reason.get()).isEqualTo(CancelReason.STREAM_OVERFLOW);
        tasks.remove().run();
        assertThat(writer.sequences).isEmpty();
    }

    @Test void byteOverflowCountsUtf8AndNeverEnqueuesOversizeFrame() throws Exception {
        WriterProbe writer = new WriterProbe();
        AtomicReference<CancelReason> reason = new AtomicReference<>();
        BoundedSseChannel channel = new BoundedSseChannel(new ObjectMapper(), Runnable::run, writer, 512, 256, reason::set);
        channel.accept(frame(1, "测".repeat(100)));
        assertThat(writer.disconnected.await(1, TimeUnit.SECONDS)).isTrue();
        assertThat(writer.sequences).isEmpty();
        assertThat(reason.get()).isEqualTo(CancelReason.STREAM_OVERFLOW);
    }

    @Test void writerRejectionBreaksConnection() throws Exception {
        WriterProbe writer = new WriterProbe();
        BoundedSseChannel channel = new BoundedSseChannel(new ObjectMapper(), task -> { throw new RejectedExecutionException(); },
                writer, 512, 4194304, reason -> {});
        channel.accept(frame(1, "delta"));
        assertThat(channel.isBroken()).isTrue();
        assertThat(writer.disconnected.await(1, TimeUnit.SECONDS)).isTrue();
    }

    @Test void disabledChannelBoundsFramesUntilServletIsReady() throws Exception {
        WriterProbe writer = new WriterProbe();
        BoundedSseChannel channel = new BoundedSseChannel(new ObjectMapper(), Runnable::run, writer, 512, 4194304,
                reason -> {}, false);
        channel.accept(frame(1, "delta"));
        channel.finish();
        assertThat(writer.sequences).isEmpty();
        channel.enable();
        assertThat(writer.completed.await(1, TimeUnit.SECONDS)).isTrue();
        assertThat(writer.sequences).containsExactly(1L);
    }

    @Test void inFlightFrameRemainsChargedToCapacityWithoutBlockingProducer() throws Exception {
        CountDownLatch writing = new CountDownLatch(1), release = new CountDownLatch(1), disconnected = new CountDownLatch(1);
        BoundedSseChannel.Writer slowWriter = new BoundedSseChannel.Writer() {
            public void send(RunEvent event, String json) throws Exception {
                writing.countDown();
                release.await(3, TimeUnit.SECONDS);
            }
            public void complete() {}
            public void disconnect() { disconnected.countDown(); }
        };
        try (ExecutorService writers = Executors.newSingleThreadExecutor()) {
            BoundedSseChannel channel = new BoundedSseChannel(new ObjectMapper(), writers, slowWriter, 1, 1000, reason -> {});
            channel.accept(frame(1, "first"));
            assertThat(writing.await(1, TimeUnit.SECONDS)).isTrue();
            try {
                channel.accept(frame(2, "overflow"));
                assertThat(disconnected.await(1, TimeUnit.SECONDS)).isTrue();
                assertThat(channel.isBroken()).isTrue();
            } finally { release.countDown(); }
        }
    }
}

