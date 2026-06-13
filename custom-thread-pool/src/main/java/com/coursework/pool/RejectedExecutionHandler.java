package com.coursework.pool;

// Что делать с задачей, когда очереди полны и потоков уже максимум.
@FunctionalInterface
public interface RejectedExecutionHandler {
    void rejectedExecution(Runnable task, CustomThreadPool pool);
}
