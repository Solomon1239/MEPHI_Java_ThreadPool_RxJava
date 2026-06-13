package com.coursework.rx.schedulers;

import com.coursework.rx.Scheduler;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

// Schedulers.single() — один поток (FIFO). Строгий порядок и никаких гонок.
public class SingleThreadScheduler implements Scheduler {

    private final ExecutorService executor = Executors.newSingleThreadExecutor(new RxThreadFactory("RxSingle"));

    @Override
    public void execute(Runnable task) {
        executor.execute(task);
    }

    @Override
    public void shutdown() {
        executor.shutdown();
    }
}
