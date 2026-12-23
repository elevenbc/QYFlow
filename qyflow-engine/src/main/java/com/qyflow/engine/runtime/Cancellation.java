package com.qyflow.engine.runtime;

import java.util.*;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicBoolean;

/** Hooks are registered and removed under the same lock as cancellation. */
public final class Cancellation {
    private final AtomicBoolean cancelled = new AtomicBoolean();
    private final Set<Runnable> hooks = new LinkedHashSet<>();

    public boolean isCancelled() { return cancelled.get(); }
    public void check() {
        if (isCancelled() || Thread.currentThread().isInterrupted()) throw new CancellationException("Execution cancelled");
    }

    public AutoCloseable onCancel(Runnable hook) {
        synchronized (hooks) {
            if (!cancelled.get()) {
                hooks.add(hook);
                return () -> { synchronized (hooks) { hooks.remove(hook); } };
            }
        }
        invoke(hook);
        return () -> {};
    }

    public boolean cancel() {
        List<Runnable> pending;
        synchronized (hooks) {
            if (!cancelled.compareAndSet(false, true)) return false;
            pending = List.copyOf(hooks);
            hooks.clear();
        }
        pending.forEach(Cancellation::invoke);
        return true;
    }

    private static void invoke(Runnable hook) {
        try { hook.run(); } catch (RuntimeException ignored) { /* Remaining hooks still run. */ }
    }
}

