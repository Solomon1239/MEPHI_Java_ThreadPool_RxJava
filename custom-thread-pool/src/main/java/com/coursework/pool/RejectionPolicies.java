package com.coursework.pool;

// Готовые политики отказа. По умолчанию пул берёт abort().
public final class RejectionPolicies {

    private RejectionPolicies() {
    }

    // По умолчанию: отклоняем задачу и кидаем исключение (fail-fast).
    // Лучше явно сказать "не приняли", чем молча потерять задачу. Минус — часть задач под пиком теряется.
    public static RejectedExecutionHandler abort() {
        return (task, pool) -> {
            PoolLogger.log("[Rejected] Task " + task + " was rejected due to overload!");
            throw new java.util.concurrent.RejectedExecutionException(
                    "Task " + task + " rejected: pool overloaded");
        };
    }

    // Выполнить задачу в потоке отправителя — даёт естественное торможение (backpressure).
    public static RejectedExecutionHandler callerRuns() {
        return (task, pool) -> {
            if (pool.isShutdown()) {
                PoolLogger.log("[Rejected] Task " + task + " discarded: pool is shutting down.");
                return;
            }
            PoolLogger.log("[Rejected] Queue full, running task " + task + " in caller thread.");
            task.run();
        };
    }

    // Молча выбросить задачу (только лог). Для неважных вещей вроде телеметрии.
    public static RejectedExecutionHandler discard() {
        return (task, pool) ->
                PoolLogger.log("[Rejected] Task " + task + " discarded silently (overload).");
    }
}
