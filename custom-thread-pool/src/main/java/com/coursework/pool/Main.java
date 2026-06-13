package com.coursework.pool;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

// Демонстрация пула: нормальная нагрузка, перегрузка, submit/CompletableFuture, idle timeout.
// Запуск: mvn -q compile exec:java
public class Main {

    public static void main(String[] args) throws Exception {
        scenarioNormalLoad();
        sleep(1000);

        scenarioOverload();
        sleep(1000);

        scenarioSubmitAndCompletableFuture();
        sleep(1000);

        scenarioIdleTimeout();

        PoolLogger.log("[Main] Демонстрация завершена.");
    }

    // обычная нагрузка, потом shutdown и ждём завершения
    private static void scenarioNormalLoad() throws InterruptedException {
        banner("СЦЕНАРИЙ 1: нормальная нагрузка + shutdown()");
        CustomThreadPool pool = CustomThreadPool.builder()
                .corePoolSize(2).maxPoolSize(4)
                .queueSize(5).minSpareThreads(1)
                .keepAliveTime(5, TimeUnit.SECONDS)
                .poolName("MyPool")
                .build();

        for (int i = 1; i <= 6; i++) {
            pool.execute(new DemoTask("task-" + i, 500));
        }

        sleep(2500);
        PoolLogger.log("[Main] Вызываем shutdown()...");
        pool.shutdown();
        boolean done = pool.awaitTermination(10, TimeUnit.SECONDS);
        PoolLogger.log("[Main] Все задачи завершены: " + done + ", isTerminated=" + pool.isTerminated());
    }

    // задач больше, чем влезает -> часть отклонится политикой ABORT
    private static void scenarioOverload() throws InterruptedException {
        banner("СЦЕНАРИЙ 2: перегрузка и политика отказа (ABORT)");
        CustomThreadPool pool = CustomThreadPool.builder()
                .corePoolSize(2).maxPoolSize(2)
                .queueSize(2).minSpareThreads(0)
                .keepAliveTime(2, TimeUnit.SECONDS)
                .poolName("TightPool")
                .rejectionHandler(RejectionPolicies.abort())
                .build();

        int rejected = 0;
        for (int i = 1; i <= 12; i++) {
            try {
                pool.execute(new DemoTask("burst-" + i, 800));
            } catch (RejectedExecutionException ex) {
                rejected++;
                PoolLogger.log("[Main] Поймали отказ для burst-" + i);
            }
        }
        PoolLogger.log("[Main] Итого отклонено задач: " + rejected);
        sleep(3000);
        pool.shutdown();
        pool.awaitTermination(10, TimeUnit.SECONDS);
    }

    // submit + Future и CompletableFuture поверх нашего пула
    private static void scenarioSubmitAndCompletableFuture() throws Exception {
        banner("СЦЕНАРИЙ 3: submit() + Future и CompletableFuture");
        CustomThreadPool pool = CustomThreadPool.builder()
                .corePoolSize(2).maxPoolSize(4).queueSize(10).minSpareThreads(1)
                .poolName("FuturePool")
                .build();

        Future<Integer> future = pool.submit(() -> {
            PoolLogger.log("    -> вычисляем сумму 1..100");
            int s = 0;
            for (int i = 1; i <= 100; i++) s += i;
            return s;
        });
        PoolLogger.log("[Main] submit().get() = " + future.get());

        CompletableFuture<String> cf = CompletableFuture
                .supplyAsync(() -> "hello", pool)
                .thenApplyAsync(s -> s + " + async", pool);
        PoolLogger.log("[Main] CompletableFuture result = " + cf.get());

        pool.shutdown();
        pool.awaitTermination(10, TimeUnit.SECONDS);
    }

    // лишние потоки завершаются по простою
    private static void scenarioIdleTimeout() throws InterruptedException {
        banner("СЦЕНАРИЙ 4: idle timeout лишних потоков");
        CustomThreadPool pool = CustomThreadPool.builder()
                .corePoolSize(1).maxPoolSize(4).queueSize(2).minSpareThreads(0)
                .keepAliveTime(1, TimeUnit.SECONDS)
                .poolName("IdlePool")
                .build();

        for (int i = 1; i <= 8; i++) {
            try {
                pool.execute(new DemoTask("spike-" + i, 400));
            } catch (RejectedExecutionException ignored) {
            }
        }
        PoolLogger.log("[Main] После всплеска размер пула = " + pool.getPoolSize());
        PoolLogger.log("[Main] Ждём idle timeout...");
        sleep(3000);
        PoolLogger.log("[Main] Размер пула после простоя = " + pool.getPoolSize()
                + " (ожидаем ~corePoolSize=1)");

        pool.shutdown();
        pool.awaitTermination(10, TimeUnit.SECONDS);
    }

    private static void banner(String title) {
        synchronized (System.out) {
            System.out.println();
            System.out.println("==================================================================");
            System.out.println("  " + title);
            System.out.println("==================================================================");
        }
    }

    private static void sleep(long ms) throws InterruptedException {
        Thread.sleep(ms);
    }
}
