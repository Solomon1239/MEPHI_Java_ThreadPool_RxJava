package com.coursework.rx.schedulers;

import com.coursework.rx.Scheduler;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

// Schedulers.io() — CachedThreadPool. Для блокирующих/IO задач, где потоки много простаивают.
public class IOThreadScheduler implements Scheduler {

    private final ExecutorService executor = Executors.newCachedThreadPool(new RxThreadFactory("RxIO"));

    @Override
    public void execute(Runnable task) {
        executor.execute(task);
    }

    @Override
    public void shutdown() {
        executor.shutdown();
    }
}
