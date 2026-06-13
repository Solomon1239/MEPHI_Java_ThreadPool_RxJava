package com.coursework.rx;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

// Тесты планировщиков и subscribeOn/observeOn в несколько потоков.
class SchedulerTest {

    @Test
    void subscribeOnRunsSourceOnSchedulerThread() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<String> sourceThread = new AtomicReference<>();
        AtomicReference<String> mainThread = new AtomicReference<>(Thread.currentThread().getName());

        Observable.<Integer>create(observer -> {
                    sourceThread.set(Thread.currentThread().getName());
                    observer.onNext(1);
                    observer.onComplete();
                })
                .subscribeOn(Schedulers.io())
                .subscribe(item -> {}, t -> {}, latch::countDown);

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertNotNull(sourceThread.get());
        assertTrue(sourceThread.get().startsWith("RxIO"));   // источник пошёл в IO-поток
        assertNotEquals(mainThread.get(), sourceThread.get());
    }

    @Test
    void observeOnDeliversItemsOnSchedulerThread() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        List<Integer> received = new CopyOnWriteArrayList<>();
        AtomicReference<String> deliveryThread = new AtomicReference<>();

        Observable.just(1, 2, 3, 4, 5)
                .observeOn(Schedulers.single())   // один поток => порядок сохранится
                .subscribe(
                        item -> {
                            received.add(item);
                            deliveryThread.set(Thread.currentThread().getName());
                        },
                        t -> {},
                        latch::countDown);

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertEquals(List.of(1, 2, 3, 4, 5), received);
        assertTrue(deliveryThread.get().startsWith("RxSingle"));
    }

    @Test
    void subscribeOnAndObserveOnTogether() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        List<Integer> received = new CopyOnWriteArrayList<>();
        AtomicReference<String> srcThread = new AtomicReference<>();
        AtomicReference<String> obsThread = new AtomicReference<>();

        Observable.<Integer>create(observer -> {
                    srcThread.set(Thread.currentThread().getName());
                    for (int i = 1; i <= 3; i++) observer.onNext(i);
                    observer.onComplete();
                })
                .subscribeOn(Schedulers.io())
                .map(x -> x * 10)
                .observeOn(Schedulers.single())
                .subscribe(
                        item -> {
                            received.add(item);
                            obsThread.set(Thread.currentThread().getName());
                        },
                        t -> {},
                        latch::countDown);

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertEquals(List.of(10, 20, 30), received);
        assertTrue(srcThread.get().startsWith("RxIO"));
        assertTrue(obsThread.get().startsWith("RxSingle"));
        assertNotEquals(srcThread.get(), obsThread.get());   // производство и потребление в разных потоках
    }

    @Test
    void computationSchedulerProcessesAllItems() throws InterruptedException {
        int n = 100;
        CountDownLatch latch = new CountDownLatch(1);
        List<Integer> received = new CopyOnWriteArrayList<>();

        Observable.<Integer>create(observer -> {
                    for (int i = 0; i < n; i++) observer.onNext(i);
                    observer.onComplete();
                })
                .subscribeOn(Schedulers.computation())
                .map(x -> x + 1)
                .subscribe(received::add, t -> {}, latch::countDown);

        assertTrue(latch.await(3, TimeUnit.SECONDS));
        assertEquals(n, received.size());
    }
}
