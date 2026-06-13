package com.coursework.pool;

// Задача-заглушка для демки: спит workMillis мс и логирует начало/конец.
public class DemoTask implements Runnable {

    private final String id;
    private final long workMillis;

    public DemoTask(String id, long workMillis) {
        this.id = id;
        this.workMillis = workMillis;
    }

    @Override
    public void run() {
        PoolLogger.log("    -> " + id + " started (will work " + workMillis + " ms)");
        try {
            Thread.sleep(workMillis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            PoolLogger.log("    -> " + id + " interrupted");
            return;
        }
        PoolLogger.log("    -> " + id + " finished");
    }

    @Override
    public String toString() {
        return id;
    }
}
