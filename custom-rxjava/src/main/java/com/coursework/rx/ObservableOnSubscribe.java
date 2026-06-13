package com.coursework.rx;

// Источник Observable: получает наблюдателя и шлёт ему события.
// Может бросить исключение — его поймает subscribe и отдаст в onError.
@FunctionalInterface
public interface ObservableOnSubscribe<T> {
    void subscribe(Observer<? super T> emitter) throws Throwable;
}
