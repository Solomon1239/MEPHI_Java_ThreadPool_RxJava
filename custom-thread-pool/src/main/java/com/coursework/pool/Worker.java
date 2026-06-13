package com.coursework.pool;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

// Рабочий поток. У каждого своя очередь (одна очередь на поток) — меньше борьбы за общий замок.
public class Worker implements Runnable {

    // держим, пока выполняем задачу. По нему shutdown() отличает занятый поток от
    // простаивающего.
    final ReentrantLock lock = new ReentrantLock();

    private final CustomThreadPool pool;
    private final BlockingQueue<Runnable> queue;
    private final long keepAliveTime;
    private final TimeUnit timeUnit;

    private volatile Thread thread;

    public Worker(CustomThreadPool pool, int queueCapacity,
            long keepAliveTime, TimeUnit timeUnit) {
        this.pool = pool;
        this.queue = new LinkedBlockingQueue<>(queueCapacity);
        this.keepAliveTime = keepAliveTime;
        this.timeUnit = timeUnit;
    }

    public String getName() {
        Thread t = thread;
        return t != null ? t.getName() : "worker-pending";
    }

    public BlockingQueue<Runnable> getQueue() {
        return queue;
    }

    public int queueSize() {
        return queue.size();
    }

    public void setThread(Thread thread) {
        this.thread = thread;
    }

    public Thread getThread() {
        return thread;
    }

    @Override
    public void run() {
        try {
            Runnable task;
            while ((task = getTask()) != null) {
                lock.lock();
                try {
                    pool.beforeExecute();
                    PoolLogger.log("[Worker] " + getName() + " executes " + task);
                    task.run();
                } catch (Throwable t) {
                    // одна упавшая задача не должна убивать поток
                    PoolLogger.log("[Worker] " + getName() + " caught error while running "
                            + task + ": " + t);
                } finally {
                    pool.afterExecute();
                    lock.unlock();
                }
            }
        } finally {
            pool.workerExited(this);
            PoolLogger.log("[Worker] " + getName() + " terminated.");
        }
    }

    // Следующая задача или null, если пора завершаться:
    // shutdownNow; либо shutdown и очередь пуста; либо простой дольше keepAliveTime
    // и поток лишний.
    private Runnable getTask() {
        for (;;) {
            if (pool.isStopped()) {
                return null;
            }
            if (pool.isShutdown() && queue.isEmpty()) {
                return null;
            }
            try {
                Runnable task = queue.poll(keepAliveTime, timeUnit);
                if (task != null) {
                    return task;
                }
                if (pool.tryRetireWorker(this)) { // простояли keepAliveTime — пробуем уволиться
                    PoolLogger.log("[Worker] " + getName() + " idle timeout, stopping.");
                    return null;
                }
            } catch (InterruptedException e) {
                // разбудили из shutdown/shutdownNow — на новый круг, перепроверим условия выше
            }
        }
    }
}
