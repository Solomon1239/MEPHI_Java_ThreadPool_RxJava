package com.coursework.pool;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

// Свой пул потоков. У каждого воркера своя очередь, новые задачи раскидываем по очередям
// (Round Robin или Least Loaded) — так меньше борьбы за общий замок, чем при одной очереди.
public class CustomThreadPool implements CustomExecutor {

    public enum Balancing {
        ROUND_ROBIN,    // задача k -> воркер (k mod N)
        LEAST_LOADED    // в самую короткую очередь
    }

    private static final int RUNNING = 0;
    private static final int SHUTDOWN = 1;  // новые не берём, старые доделываем
    private static final int STOP = 2;      // новые не берём и старые не доделываем

    private final int corePoolSize;         // базовые потоки, создаём сразу
    private final int maxPoolSize;
    private final long keepAliveTime;       // простой лишнего потока до завершения
    private final TimeUnit timeUnit;
    private final int queueSize;            // размер очереди одного воркера
    private final int minSpareThreads;      // сколько свободных потоков держим про запас
    private final Balancing balancing;
    private final CustomThreadFactory threadFactory;
    private final RejectedExecutionHandler rejectionHandler;

    private final ReentrantLock mainLock = new ReentrantLock();
    private final Condition termination = mainLock.newCondition();
    private final List<Worker> workers = new ArrayList<>();
    private volatile int state = RUNNING;

    private final AtomicInteger activeCount = new AtomicInteger(0);   // сколько потоков сейчас заняты
    private final AtomicInteger rrIndex = new AtomicInteger(0);
    private final AtomicLong taskSeq = new AtomicLong(0);             // номер задачи для логов

    public CustomThreadPool(int corePoolSize, int maxPoolSize, long keepAliveTime,
                            TimeUnit timeUnit, int queueSize, int minSpareThreads,
                            String poolName, Balancing balancing,
                            RejectedExecutionHandler rejectionHandler) {
        if (corePoolSize < 0 || maxPoolSize <= 0 || maxPoolSize < corePoolSize
                || keepAliveTime < 0 || queueSize <= 0 || minSpareThreads < 0
                || minSpareThreads > maxPoolSize) {
            throw new IllegalArgumentException("Некорректные параметры пула");
        }
        this.corePoolSize = corePoolSize;
        this.maxPoolSize = maxPoolSize;
        this.keepAliveTime = keepAliveTime;
        this.timeUnit = timeUnit;
        this.queueSize = queueSize;
        this.minSpareThreads = minSpareThreads;
        this.balancing = balancing;
        this.threadFactory = new CustomThreadFactory(poolName);
        this.rejectionHandler = rejectionHandler;

        mainLock.lock();
        try {
            for (int i = 0; i < corePoolSize; i++) {   // сразу поднимаем базовые потоки
                addWorker();
            }
        } finally {
            mainLock.unlock();
        }
        PoolLogger.log("[Pool] Started: core=" + corePoolSize + ", max=" + maxPoolSize
                + ", queueSize=" + queueSize + ", minSpare=" + minSpareThreads
                + ", balancing=" + balancing);
    }

    @Override
    public void execute(Runnable command) {
        if (command == null) {
            throw new NullPointerException("command == null");
        }
        mainLock.lock();
        try {
            if (state != RUNNING) {
                rejectionHandler.rejectedExecution(command, this);
                return;
            }
            ensureSpareThreads();

            // 1) в выбранную по балансировке очередь
            Worker target = pickWorker();
            if (target != null && target.getQueue().offer(command)) {
                long id = taskSeq.incrementAndGet();
                PoolLogger.log("[Pool] Task accepted into queue #" + indexOf(target)
                        + " (id=" + id + "): " + command);
                return;
            }
            // 2) очередь полна — пробуем добавить поток
            Worker grown = addWorker();
            if (grown != null && grown.getQueue().offer(command)) {
                long id = taskSeq.incrementAndGet();
                PoolLogger.log("[Pool] Task accepted into NEW queue #" + indexOf(grown)
                        + " (id=" + id + "): " + command);
                return;
            }
            // 3) потоков максимум — ищем любую очередь со свободным местом
            for (Worker w : workers) {
                if (w.getQueue().offer(command)) {
                    long id = taskSeq.incrementAndGet();
                    PoolLogger.log("[Pool] Task accepted into queue #" + indexOf(w)
                            + " (id=" + id + ", fallback): " + command);
                    return;
                }
            }
            // 4) везде занято — отказ
            rejectionHandler.rejectedExecution(command, this);
        } finally {
            mainLock.unlock();
        }
    }

    @Override
    public <T> Future<T> submit(Callable<T> callable) {
        if (callable == null) {
            throw new NullPointerException("callable == null");
        }
        FutureTask<T> future = new FutureTask<>(callable);   // FutureTask сам и Runnable, и Future
        execute(future);
        return future;
    }

    @Override
    public void shutdown() {
        mainLock.lock();
        try {
            if (state < SHUTDOWN) {
                state = SHUTDOWN;
                PoolLogger.log("[Pool] shutdown() requested — новые задачи не принимаются, "
                        + "очереди будут доработаны.");
                interruptIdleWorkers();
            }
        } finally {
            mainLock.unlock();
        }
    }

    @Override
    public void shutdownNow() {
        mainLock.lock();
        try {
            state = STOP;
            int dropped = 0;
            for (Worker w : workers) {
                dropped += w.getQueue().size();
                w.getQueue().clear();
                Thread t = w.getThread();
                if (t != null) {
                    t.interrupt();
                }
            }
            PoolLogger.log("[Pool] shutdownNow() requested — прерываем потоки, "
                    + "отброшено невыполненных задач: " + dropped);
        } finally {
            mainLock.unlock();
        }
    }

    public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
        long nanos = unit.toNanos(timeout);
        mainLock.lock();
        try {
            while (!(workers.isEmpty() && state >= SHUTDOWN)) {
                if (nanos <= 0) {
                    return false;
                }
                nanos = termination.awaitNanos(nanos);
            }
            return true;
        } finally {
            mainLock.unlock();
        }
    }

    // --- вызывают воркеры ---

    void beforeExecute() {
        activeCount.incrementAndGet();
    }

    void afterExecute() {
        activeCount.decrementAndGet();
    }

    // уволить простаивающий воркер можно, только если потоков больше core и его очередь пуста
    boolean tryRetireWorker(Worker worker) {
        mainLock.lock();
        try {
            if (workers.size() > corePoolSize && worker.getQueue().isEmpty()) {
                workers.remove(worker);
                return true;
            }
            return false;
        } finally {
            mainLock.unlock();
        }
    }

    void workerExited(Worker worker) {
        mainLock.lock();
        try {
            workers.remove(worker);
            if (workers.isEmpty() && state >= SHUTDOWN) {
                termination.signalAll();   // последний воркер вышел — будим awaitTermination
            }
        } finally {
            mainLock.unlock();
        }
    }

    boolean isShutdown() {
        return state >= SHUTDOWN;
    }

    boolean isStopped() {
        return state == STOP;
    }

    public boolean isTerminated() {
        mainLock.lock();
        try {
            return state >= SHUTDOWN && workers.isEmpty();
        } finally {
            mainLock.unlock();
        }
    }

    public int getPoolSize() {
        mainLock.lock();
        try {
            return workers.size();
        } finally {
            mainLock.unlock();
        }
    }

    public int getActiveCount() {
        return activeCount.get();
    }

    public long getQueuedTaskCount() {
        mainLock.lock();
        try {
            long sum = 0;
            for (Worker w : workers) {
                sum += w.queueSize();
            }
            return sum;
        } finally {
            mainLock.unlock();
        }
    }

    // --- внутреннее, всё под mainLock ---

    // держим минимум свободных потоков: если их меньше minSpareThreads — досоздаём до max
    private void ensureSpareThreads() {
        int free = workers.size() - activeCount.get();
        while (free < minSpareThreads && workers.size() < maxPoolSize) {
            if (addWorker() == null) {
                break;
            }
            free = workers.size() - activeCount.get();
            PoolLogger.log("[Pool] minSpareThreads: добавлен резервный поток, свободных=" + free);
        }
    }

    private Worker addWorker() {
        if (state == STOP || workers.size() >= maxPoolSize) {
            return null;
        }
        Worker worker = new Worker(this, queueSize, keepAliveTime, timeUnit);
        Thread thread = threadFactory.newThread(worker);
        worker.setThread(thread);
        workers.add(worker);
        thread.start();
        return worker;
    }

    private Worker pickWorker() {
        if (workers.isEmpty()) {
            return null;
        }
        if (balancing == Balancing.LEAST_LOADED) {
            Worker best = workers.get(0);
            for (Worker w : workers) {
                if (w.queueSize() < best.queueSize()) {
                    best = w;
                }
            }
            return best;
        }
        int idx = Math.floorMod(rrIndex.getAndIncrement(), workers.size());
        return workers.get(idx);
    }

    private int indexOf(Worker worker) {
        return workers.indexOf(worker);
    }

    // будим только простаивающие воркеры: tryLock берёт замок лишь у тех, кто сейчас не в задаче,
    // поэтому выполняющиеся задачи не прерываем
    private void interruptIdleWorkers() {
        for (Worker w : workers) {
            if (w.lock.tryLock()) {
                try {
                    Thread t = w.getThread();
                    if (t != null) {
                        t.interrupt();
                    }
                } finally {
                    w.lock.unlock();
                }
            }
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private int corePoolSize = 2;
        private int maxPoolSize = 4;
        private long keepAliveTime = 5;
        private TimeUnit timeUnit = TimeUnit.SECONDS;
        private int queueSize = 5;
        private int minSpareThreads = 1;
        private String poolName = "MyPool";
        private Balancing balancing = Balancing.ROUND_ROBIN;
        private RejectedExecutionHandler rejectionHandler = RejectionPolicies.abort();

        public Builder corePoolSize(int v) { this.corePoolSize = v; return this; }
        public Builder maxPoolSize(int v) { this.maxPoolSize = v; return this; }
        public Builder keepAliveTime(long v, TimeUnit u) { this.keepAliveTime = v; this.timeUnit = u; return this; }
        public Builder queueSize(int v) { this.queueSize = v; return this; }
        public Builder minSpareThreads(int v) { this.minSpareThreads = v; return this; }
        public Builder poolName(String v) { this.poolName = v; return this; }
        public Builder balancing(Balancing v) { this.balancing = v; return this; }
        public Builder rejectionHandler(RejectedExecutionHandler v) { this.rejectionHandler = v; return this; }

        public CustomThreadPool build() {
            return new CustomThreadPool(corePoolSize, maxPoolSize, keepAliveTime, timeUnit,
                    queueSize, minSpareThreads, poolName, balancing, rejectionHandler);
        }
    }
}
