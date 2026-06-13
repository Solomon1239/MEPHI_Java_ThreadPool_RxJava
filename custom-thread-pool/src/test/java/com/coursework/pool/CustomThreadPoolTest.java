package com.coursework.pool;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

// Несколько тестов на ключевую логику: выполнение задач, submit, отказ, поведение после shutdown.
class CustomThreadPoolTest {

    @Test
    void executesAllSubmittedTasks() throws InterruptedException {
        CustomThreadPool pool = CustomThreadPool.builder()
                .corePoolSize(2).maxPoolSize(4).queueSize(50).minSpareThreads(1)
                .poolName("TestPool").build();

        int n = 20;
        CountDownLatch latch = new CountDownLatch(n);
        AtomicInteger counter = new AtomicInteger();
        for (int i = 0; i < n; i++) {
            pool.execute(() -> {
                counter.incrementAndGet();
                latch.countDown();
            });
        }
        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertEquals(n, counter.get());

        pool.shutdown();
        assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        assertTrue(pool.isTerminated());
    }

    @Test
    void submitReturnsResult() throws Exception {
        CustomThreadPool pool = CustomThreadPool.builder()
                .corePoolSize(1).maxPoolSize(2).queueSize(10).poolName("SubmitPool").build();

        Future<Integer> f = pool.submit(() -> 6 * 7);
        assertEquals(42, f.get(5, TimeUnit.SECONDS));

        pool.shutdown();
        assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
    }

    @Test
    void rejectsWhenOverloaded() {
        CustomThreadPool pool = CustomThreadPool.builder()
                .corePoolSize(1).maxPoolSize(1).queueSize(1).minSpareThreads(0)
                .poolName("Tiny").rejectionHandler(RejectionPolicies.abort()).build();

        // заняли единственный поток надолго и забили очередь — дальше должен быть отказ
        pool.execute(() -> sleepQuietly(1000));
        boolean sawRejection = false;
        for (int i = 0; i < 50; i++) {
            try {
                pool.execute(() -> sleepQuietly(1000));
            } catch (RejectedExecutionException e) {
                sawRejection = true;
                break;
            }
        }
        assertTrue(sawRejection);
        pool.shutdownNow();
    }

    @Test
    void rejectsAfterShutdown() throws InterruptedException {
        CustomThreadPool pool = CustomThreadPool.builder()
                .corePoolSize(1).maxPoolSize(2).queueSize(5).poolName("ShutPool").build();
        pool.shutdown();
        assertThrows(RejectedExecutionException.class, () -> pool.execute(() -> {}));
        pool.awaitTermination(5, TimeUnit.SECONDS);
    }

    private static void sleepQuietly(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
