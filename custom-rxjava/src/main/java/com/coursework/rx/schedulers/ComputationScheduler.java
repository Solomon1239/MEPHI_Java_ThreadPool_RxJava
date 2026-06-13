package com.coursework.rx.schedulers;

import com.coursework.rx.Scheduler;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

// Schedulers.computation() — FixedThreadPool на число ядер. Для CPU-bound задач.
public class ComputationScheduler implements Scheduler {

    private final ExecutorService executor = Executors.newFixedThreadPool(
            Math.max(1, Runtime.getRuntime().availableProcessors()),
            new RxThreadFactory("RxComputation"));

    @Override
    public void execute(Runnable task) {
        executor.execute(task);
    }

    @Override
    public void shutdown() {
        executor.shutdown();
    }
}
