package com.coursework.pool;

import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

// Создаёт потоки с именами вида MyPool-worker-1 и логирует их создание.
public class CustomThreadFactory implements ThreadFactory {

    private final String poolName;
    private final AtomicInteger threadCounter = new AtomicInteger(1);

    public CustomThreadFactory(String poolName) {
        this.poolName = poolName;
    }

    @Override
    public Thread newThread(Runnable r) {
        String threadName = poolName + "-worker-" + threadCounter.getAndIncrement();
        PoolLogger.log("[ThreadFactory] Creating new thread: " + threadName);
        Thread thread = new Thread(r, threadName);
        thread.setDaemon(false);
        // чтобы упавшая с исключением задача не осталась незамеченной
        thread.setUncaughtExceptionHandler((t, e) ->
                PoolLogger.log("[ThreadFactory] Uncaught exception in " + t.getName() + ": " + e));
        return thread;
    }
}
