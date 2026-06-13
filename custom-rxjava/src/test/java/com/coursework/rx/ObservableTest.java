package com.coursework.rx;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

// Тесты базовых вещей, операторов, обработки ошибок и Disposable.
class ObservableTest {

    @Test
    void createAndSubscribeDeliversAllItemsThenComplete() {
        List<Integer> received = new ArrayList<>();
        AtomicBoolean completed = new AtomicBoolean(false);
        AtomicReference<Throwable> error = new AtomicReference<>();

        Observable.create((ObservableOnSubscribe<Integer>) observer -> {
            observer.onNext(1);
            observer.onNext(2);
            observer.onNext(3);
            observer.onComplete();
        }).subscribe(received::add, error::set, () -> completed.set(true));

        assertEquals(List.of(1, 2, 3), received);
        assertTrue(completed.get());
        assertNull(error.get());
    }

    @Test
    void mapTransformsItems() {
        List<String> received = new ArrayList<>();
        Observable.just(1, 2, 3)
                .map(x -> "n" + x)
                .subscribe(received::add);
        assertEquals(List.of("n1", "n2", "n3"), received);
    }

    @Test
    void filterRemovesItems() {
        List<Integer> received = new ArrayList<>();
        Observable.just(1, 2, 3, 4, 5, 6)
                .filter(x -> x % 2 == 0)
                .subscribe(received::add);
        assertEquals(List.of(2, 4, 6), received);
    }

    @Test
    void chainedMapAndFilter() {
        List<Integer> received = new ArrayList<>();
        Observable.just(1, 2, 3, 4, 5)
                .filter(x -> x > 2)
                .map(x -> x * x)
                .subscribe(received::add);
        assertEquals(List.of(9, 16, 25), received);
    }

    @Test
    void flatMapFlattensInnerObservables() {
        List<Integer> received = new ArrayList<>();
        AtomicBoolean completed = new AtomicBoolean(false);

        Observable.just(1, 2, 3)
                .flatMap(x -> Observable.just(x, x * 10))
                .subscribe(received::add, t -> {}, () -> completed.set(true));

        assertEquals(List.of(1, 10, 2, 20, 3, 30), received);
        assertTrue(completed.get());
    }

    @Test
    void errorFromSourceGoesToOnError() {
        AtomicReference<Throwable> error = new AtomicReference<>();
        AtomicBoolean completed = new AtomicBoolean(false);

        Observable.<Integer>create(observer -> {
            observer.onNext(1);
            throw new IllegalStateException("boom");
        }).subscribe(item -> {}, error::set, () -> completed.set(true));

        assertNotNull(error.get());
        assertEquals("boom", error.get().getMessage());
        assertFalse(completed.get());   // после onError onComplete не зовётся
    }

    @Test
    void errorInMapOperatorIsCaught() {
        AtomicReference<Throwable> error = new AtomicReference<>();
        List<Integer> received = new ArrayList<>();

        Observable.just(2, 1, 0, 4)
                .map(x -> 10 / x)   // деление на ноль на третьем элементе
                .subscribe(received::add, error::set, () -> {});

        assertTrue(error.get() instanceof ArithmeticException);
        assertEquals(List.of(5, 10), received);   // успели прийти 10/2 и 10/1
    }

    @Test
    void noEmissionsAfterTerminal() {
        AtomicInteger onNextCount = new AtomicInteger();
        AtomicInteger onCompleteCount = new AtomicInteger();

        // источник нарушает контракт (эмитит после onComplete) — SafeObserver должен защитить
        Observable.<Integer>create(observer -> {
            observer.onNext(1);
            observer.onComplete();
            observer.onNext(2);
            observer.onComplete();
        }).subscribe(x -> onNextCount.incrementAndGet(), t -> {}, onCompleteCount::incrementAndGet);

        assertEquals(1, onNextCount.get());
        assertEquals(1, onCompleteCount.get());
    }

    @Test
    void disposableStopsEmissions() throws InterruptedException {
        // отмену в середине проверяю на асинхронном источнике: subscribe() возвращает
        // Disposable до эмиссии. Две защёлки делают тест детерминированным.
        List<Integer> received = new CopyOnWriteArrayList<>();
        CountDownLatch firstTwoDelivered = new CountDownLatch(1);
        CountDownLatch disposeCalled = new CountDownLatch(1);

        Disposable d = Observable.<Integer>create(observer -> {
            observer.onNext(1);
            observer.onNext(2);
            firstTwoDelivered.countDown();
            disposeCalled.await();
            observer.onNext(3);
            observer.onNext(4);
            observer.onComplete();
        }).subscribeOn(Schedulers.io()).subscribe(received::add);

        assertTrue(firstTwoDelivered.await(2, TimeUnit.SECONDS));
        d.dispose();
        disposeCalled.countDown();
        Thread.sleep(100);

        assertTrue(d.isDisposed());
        assertEquals(List.of(1, 2), received);
    }
}
