package com.coursework.rx;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

// Демка мини-RxJava. Запуск: mvn -q compile exec:java
public class Main {

    public static void main(String[] args) throws InterruptedException {
        basics();
        mapFilter();
        flatMapDemo();
        errorHandling();
        disposableDemo();
        threadingDemo();

        TimeUnit.MILLISECONDS.sleep(800);
        System.out.println("\n[Main] Демонстрация завершена.");

        // гасим пулы, иначе exec:java ругается на "зависшие" потоки
        Schedulers.io().shutdown();
        Schedulers.computation().shutdown();
        Schedulers.single().shutdown();
    }

    private static void basics() {
        banner("1. create() + subscribe()");
        Observable.create(observer -> {
            observer.onNext(10);
            observer.onNext(20);
            observer.onComplete();
        }).subscribe(
                item -> System.out.println("onNext = " + item),
                err -> System.out.println("onError = " + err),
                () -> System.out.println("onComplete"));
    }

    private static void mapFilter() {
        banner("2. map() + filter()");
        Observable.just(1, 2, 3, 4, 5, 6)
                .filter(x -> x % 2 == 0)
                .map(x -> "value=" + (x * 10))
                .subscribe(System.out::println);
    }

    private static void flatMapDemo() {
        banner("3. flatMap()");
        Observable.just(1, 2, 3)
                .flatMap(x -> Observable.just(x, x * 100))
                .subscribe(
                        item -> System.out.println("flatMap onNext = " + item),
                        err -> System.out.println("onError = " + err),
                        () -> System.out.println("flatMap onComplete"));
    }

    private static void errorHandling() {
        banner("4. Обработка ошибок (onError)");
        Observable.just(2, 0, 4)
                .map(x -> 100 / x)   // деление на 0 -> ArithmeticException
                .subscribe(
                        item -> System.out.println("result = " + item),
                        err -> System.out.println("Пойман onError: " + err),
                        () -> System.out.println("onComplete (не должно вызваться)"));
    }

    private static void disposableDemo() throws InterruptedException {
        banner("5. Disposable (отмена подписки)");
        // источник асинхронный, поэтому subscribe() возвращает Disposable до эмиссии — можно отменить
        java.util.concurrent.CountDownLatch firstTwo = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch proceed = new java.util.concurrent.CountDownLatch(1);

        Disposable d = Observable.<Integer>create(observer -> {
            observer.onNext(1);
            observer.onNext(2);
            firstTwo.countDown();
            proceed.await();
            observer.onNext(3);   // уже не дойдёт — подписка отменена
            observer.onNext(4);
            observer.onComplete();
        }).subscribeOn(Schedulers.io())
                .subscribe(item -> System.out.println("got " + item));

        firstTwo.await();
        System.out.println("  -> dispose() после первых двух элементов");
        d.dispose();
        proceed.countDown();
        Thread.sleep(100);
        System.out.println("isDisposed = " + d.isDisposed() + " (элементы 3 и 4 не пришли)");
    }

    private static void threadingDemo() throws InterruptedException {
        banner("6. subscribeOn(io) + observeOn(single)");
        Observable.<Integer>create(observer -> {
            System.out.println("[" + Thread.currentThread().getName() + "] источник эмитит");
            observer.onNext(1);
            observer.onNext(2);
            observer.onNext(3);
            observer.onComplete();
        })
                .subscribeOn(Schedulers.io())
                .map(x -> {
                    System.out.println("[" + Thread.currentThread().getName() + "] map " + x);
                    return x * 2;
                })
                .observeOn(Schedulers.single())
                .subscribe(item -> System.out.println("[" + Thread.currentThread().getName()
                        + "] onNext = " + item));
        LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(300));
    }

    private static void banner(String title) {
        System.out.println();
        System.out.println("====== " + title + " ======");
    }
}
