package com.coursework.pool;

import java.util.concurrent.Callable;
import java.util.concurrent.Executor;
import java.util.concurrent.Future;

// Интерфейс пула из задания. Наследует Executor, поэтому пул можно отдавать в CompletableFuture.
public interface CustomExecutor extends Executor {

    @Override
    void execute(Runnable command);

    <T> Future<T> submit(Callable<T> callable);

    void shutdown();     // доделать очереди и остановиться

    void shutdownNow();  // остановиться сразу, очереди не доделывать
}
