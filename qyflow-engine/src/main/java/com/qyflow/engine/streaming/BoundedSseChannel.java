package com.qyflow.engine.streaming;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.qyflow.engine.runtime.CancelReason;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Consumer;

/** Serializes before enqueueing and accounts for bytes until a frame has been written. */
public final class BoundedSseChannel implements Consumer<RunEvent> {
    public interface Writer {
        void send(RunEvent event, String json) throws Exception;
        void complete();
        void disconnect();
    }

    private record Frame(RunEvent event, String json, long bytes) {}
    private final Deque<Frame> queue = new ArrayDeque<>();
    private final ObjectMapper mapper;
    private final Executor executor;
    private final Writer writer;
    private final int maxFrames;
    private final long maxBytes;
    private final Consumer<CancelReason> cancellation;
    private long bytes;
    private int frames;
    private boolean draining, finished, broken, completed, enabled;

    public BoundedSseChannel(ObjectMapper mapper, Executor executor, Writer writer, int maxFrames,
                             long maxBytes, Consumer<CancelReason> cancellation) {
        this(mapper, executor, writer, maxFrames, maxBytes, cancellation, true);
    }

    public BoundedSseChannel(ObjectMapper mapper, Executor executor, Writer writer, int maxFrames,
                             long maxBytes, Consumer<CancelReason> cancellation, boolean enabled) {
        this.mapper = mapper;
        this.executor = executor;
        this.writer = writer;
        this.maxFrames = maxFrames;
        this.maxBytes = maxBytes;
        this.cancellation = cancellation;
        this.enabled = enabled;
    }

    public static Writer emitterWriter(SseEmitter emitter) {
        return new Writer() {
            public void send(RunEvent event, String json) throws Exception {
                emitter.send(SseEmitter.event().id(Long.toString(event.seq())).name(event.type()).data(json));
            }
            public void complete() { emitter.complete(); }
            public void disconnect() { emitter.completeWithError(new IllegalStateException("SSE connection closed")); }
        };
    }

    @Override public void accept(RunEvent event) {
        Frame frame;
        try {
            String json = mapper.writeValueAsString(event);
            long size = ("id:" + event.seq() + "\nevent:" + event.type() + "\ndata:" + json + "\n\n")
                    .getBytes(StandardCharsets.UTF_8).length;
            frame = new Frame(event, json, size);
        } catch (Exception ex) {
            breakChannel(CancelReason.CLIENT_DISCONNECTED);
            return;
        }
        boolean overflow;
        synchronized (this) {
            if (broken || finished) return;
            overflow = frames >= maxFrames || frame.bytes() > maxBytes - bytes;
            if (!overflow) {
                queue.addLast(frame);
                frames++;
                bytes += frame.bytes();
            } else {
                markBroken();
            }
        }
        if (overflow) disconnect(CancelReason.STREAM_OVERFLOW);
        else schedule();
    }

    public void finish() {
        synchronized (this) { finished = true; }
        schedule();
    }

    public void enable() {
        synchronized (this) { enabled = true; }
        schedule();
    }

    public void clientDisconnected() { breakChannel(CancelReason.CLIENT_DISCONNECTED); }
    public synchronized boolean isBroken() { return broken; }

    private void schedule() {
        synchronized (this) {
            if (!enabled || draining || broken || completed || (queue.isEmpty() && !finished)) return;
            draining = true;
        }
        submit();
    }

    private void submit() {
        try { executor.execute(this::drain); }
        catch (RejectedExecutionException ex) { breakChannel(CancelReason.STREAM_OVERFLOW); }
    }

    private void drain() {
        try {
            for (int i = 0; i < 32; i++) {
                Frame frame;
                synchronized (this) {
                    if (broken) return;
                    frame = queue.pollFirst();
                }
                if (frame == null) break;
                writer.send(frame.event(), frame.json());
                synchronized (this) {
                    if (broken) return;
                    frames--;
                    bytes -= frame.bytes();
                }
            }
            boolean complete, reschedule;
            synchronized (this) {
                if (broken) return;
                complete = queue.isEmpty() && finished;
                if (complete) completed = true;
                reschedule = !queue.isEmpty();
                draining = reschedule;
            }
            if (complete) writer.complete();
            else if (reschedule) submit();
        } catch (Exception ex) {
            breakChannel(CancelReason.CLIENT_DISCONNECTED);
        }
    }

    private void breakChannel(CancelReason reason) {
        synchronized (this) {
            if (broken || completed) return;
            markBroken();
        }
        disconnect(reason);
    }

    private void markBroken() {
        broken = true;
        queue.clear();
        frames = 0;
        bytes = 0;
    }

    private void disconnect(CancelReason reason) {
        // Cancellation and servlet completion must not run on a producer thread.
        Thread.startVirtualThread(() -> {
            try { cancellation.accept(reason); }
            finally { writer.disconnect(); }
        });
    }
}

