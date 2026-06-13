package com.coursework.rx;

// Приёмник событий потока (паттерн Observer).
// Контракт: ноль или больше onNext, затем ровно один onComplete либо onError.
public interface Observer<T> {
    void onNext(T item);
    void onError(Throwable t);
    void onComplete();
}
