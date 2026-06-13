package com.coursework.rx;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Predicate;

// Поток данных (push-модель). Холодный: источник запускается заново на каждую подписку.
// Операторы и subscribeOn/observeOn только строят цепочку, она оживает при subscribe().
public class Observable<T> {

    private final ObservableOnSubscribe<T> source;

    private Observable(ObservableOnSubscribe<T> source) {
        this.source = source;
    }

    public static <T> Observable<T> create(ObservableOnSubscribe<T> source) {
        return new Observable<>(source);
    }

    @SafeVarargs
    public static <T> Observable<T> just(T... items) {
        return create(observer -> {
            for (T item : items) {
                observer.onNext(item);
            }
            observer.onComplete();
        });
    }

    public static <T> Observable<T> fromIterable(Iterable<? extends T> items) {
        return create(observer -> {
            for (T item : items) {
                observer.onNext(item);
            }
            observer.onComplete();
        });
    }

    public static <T> Observable<T> error(Throwable t) {
        return create(observer -> observer.onError(t));
    }

    // Подписка. Источник оборачиваем в SafeObserver, любое исключение из него
    // уводим в onError.
    public Disposable subscribe(Observer<? super T> observer) {
        SafeObserver<T> safe = new SafeObserver<>(observer);
        try {
            source.subscribe(safe);
        } catch (Throwable t) {
            safe.onError(t);
        }
        return safe;
    }

    public Disposable subscribe(java.util.function.Consumer<? super T> onNext) {
        return subscribe(onNext, t -> {
        }, () -> {
        });
    }

    public Disposable subscribe(java.util.function.Consumer<? super T> onNext,
            java.util.function.Consumer<? super Throwable> onError,
            Runnable onComplete) {
        return subscribe(new Observer<T>() {
            @Override
            public void onNext(T item) {
                onNext.accept(item);
            }

            @Override
            public void onError(Throwable t) {
                onError.accept(t);
            }

            @Override
            public void onComplete() {
                onComplete.run();
            }
        });
    }

    // применяем функцию к каждому элементу; если она бросит — уводим в onError
    public <R> Observable<R> map(Function<? super T, ? extends R> mapper) {
        return create(downstream -> subscribe(new Observer<T>() {
            @Override
            public void onNext(T item) {
                try {
                    downstream.onNext(mapper.apply(item));
                } catch (Throwable e) {
                    downstream.onError(e);
                }
            }

            @Override
            public void onError(Throwable t) {
                downstream.onError(t);
            }

            @Override
            public void onComplete() {
                downstream.onComplete();
            }
        }));
    }

    // пропускаем только то, что проходит предикат
    public Observable<T> filter(Predicate<? super T> predicate) {
        return create(downstream -> subscribe(new Observer<T>() {
            @Override
            public void onNext(T item) {
                try {
                    if (predicate.test(item)) {
                        downstream.onNext(item);
                    }
                } catch (Throwable e) {
                    downstream.onError(e);
                }
            }

            @Override
            public void onError(Throwable t) {
                downstream.onError(t);
            }

            @Override
            public void onComplete() {
                downstream.onComplete();
            }
        }));
    }

    // каждый элемент -> вложенный Observable, всё сливаем в один поток.
    // active считает незакрытые источники (старт 1 — внешний); onComplete отдаём,
    // когда стало 0.
    public <R> Observable<R> flatMap(Function<? super T, ? extends Observable<? extends R>> mapper) {
        return create(downstream -> {
            AtomicInteger active = new AtomicInteger(1);

            subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    Observable<? extends R> inner;
                    try {
                        inner = mapper.apply(item);
                    } catch (Throwable e) {
                        downstream.onError(e);
                        return;
                    }
                    active.incrementAndGet();
                    inner.subscribe(new Observer<R>() {
                        @Override
                        public void onNext(R r) {
                            downstream.onNext(r);
                        }

                        @Override
                        public void onError(Throwable t) {
                            downstream.onError(t);
                        }

                        @Override
                        public void onComplete() {
                            if (active.decrementAndGet() == 0) {
                                downstream.onComplete();
                            }
                        }
                    });
                }

                @Override
                public void onError(Throwable t) {
                    downstream.onError(t);
                }

                @Override
                public void onComplete() {
                    if (active.decrementAndGet() == 0) {
                        downstream.onComplete();
                    }
                }
            });
        });
    }

    // выполнить работу источника в потоке планировщика
    public Observable<T> subscribeOn(Scheduler scheduler) {
        return create(downstream -> scheduler.execute(() -> subscribe(downstream)));
    }

    // доставлять события в потоке планировщика
    // строгий порядок — только с single(); на пуле порядок может смениться, но
    // гонок нет.
    public Observable<T> observeOn(Scheduler scheduler) {
        return create(downstream -> subscribe(new Observer<T>() {
            @Override
            public void onNext(T item) {
                scheduler.execute(() -> downstream.onNext(item));
            }

            @Override
            public void onError(Throwable t) {
                scheduler.execute(() -> downstream.onError(t));
            }

            @Override
            public void onComplete() {
                scheduler.execute(downstream::onComplete);
            }
        }));
    }
}
