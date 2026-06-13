package com.coursework.rx;

// Ручка подписки: отменить и узнать, отменена ли.
public interface Disposable {
    void dispose();
    boolean isDisposed();
}
