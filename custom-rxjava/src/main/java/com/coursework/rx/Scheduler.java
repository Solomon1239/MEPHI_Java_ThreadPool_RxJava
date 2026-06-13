package com.coursework.rx;

// Планировщик — пул потоков, в котором выполняется работа (для subscribeOn/observeOn).
public interface Scheduler {
    void execute(Runnable task);

    default void shutdown() {
    }
}
