package com.coursework.rx;

import com.coursework.rx.schedulers.ComputationScheduler;
import com.coursework.rx.schedulers.IOThreadScheduler;
import com.coursework.rx.schedulers.SingleThreadScheduler;

// Фабрика планировщиков, как Schedulers.io()/computation()/single() в RxJava.
// Создаём лениво и переиспользуем один экземпляр.
public final class Schedulers {

    private static volatile Scheduler io;
    private static volatile Scheduler computation;
    private static volatile Scheduler single;

    private Schedulers() {
    }

    public static Scheduler io() {
        if (io == null) {
            synchronized (Schedulers.class) {
                if (io == null) {
                    io = new IOThreadScheduler();
                }
            }
        }
        return io;
    }

    public static Scheduler computation() {
        if (computation == null) {
            synchronized (Schedulers.class) {
                if (computation == null) {
                    computation = new ComputationScheduler();
                }
            }
        }
        return computation;
    }

    public static Scheduler single() {
        if (single == null) {
            synchronized (Schedulers.class) {
                if (single == null) {
                    single = new SingleThreadScheduler();
                }
            }
        }
        return single;
    }
}
