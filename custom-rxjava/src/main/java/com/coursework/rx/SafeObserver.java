package com.coursework.rx;

import java.util.concurrent.atomic.AtomicBoolean;

// Обёртка над пользовательским Observer: держит контракт (после терминального сигнала
// ничего не пропускает, терминал один), сама является Disposable и потокобезопасна.
final class SafeObserver<T> implements Observer<T>, Disposable {

    private final Observer<? super T> downstream;
    private final AtomicBoolean disposed = new AtomicBoolean(false);
    private final AtomicBoolean terminated = new AtomicBoolean(false);
    private final Object lock = new Object();

    SafeObserver(Observer<? super T> downstream) {
        this.downstream = downstream;
    }

    @Override
    public void onNext(T item) {
        if (disposed.get() || terminated.get()) {
            return;
        }
        synchronized (lock) {
            if (disposed.get() || terminated.get()) {
                return;
            }
            downstream.onNext(item);
        }
    }

    @Override
    public void onError(Throwable t) {
        if (disposed.get() || !terminated.compareAndSet(false, true)) { // терминал только один раз
            return;
        }
        synchronized (lock) {
            downstream.onError(t);
        }
    }

    @Override
    public void onComplete() {
        if (disposed.get() || !terminated.compareAndSet(false, true)) {
            return;
        }
        synchronized (lock) {
            downstream.onComplete();
        }
    }

    @Override
    public void dispose() {
        disposed.set(true);
    }

    @Override
    public boolean isDisposed() {
        return disposed.get();
    }
}
