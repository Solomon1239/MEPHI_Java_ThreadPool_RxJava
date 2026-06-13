# Задание 2. Своя мини-RxJava

Упрощённая версия RxJava: Observable/Observer, операторы map/filter/flatMap, переключение
потоков (Scheduler, subscribeOn/observeOn) и отмена подписки (Disposable). Java 17, Maven.

## Запуск

- тесты: `mvn -q test`
- демка: `mvn -q compile exec:java`

## Структура

```
src/main/java/com/coursework/rx/
  Observer.java               onNext / onError / onComplete
  Observable.java             create, subscribe, map, filter, flatMap, subscribeOn, observeOn
  SafeObserver.java           держит контракт + потокобезопасность + Disposable
  Disposable.java             отмена подписки
  Scheduler.java              интерфейс планировщика
  Schedulers.java             фабрика io() / computation() / single()
  schedulers/                 три реализации Scheduler
  Main.java                   демонстрация
src/test/java/...             ObservableTest, SchedulerTest
```

## Как устроено

Всё держится на трёх вещах:

- **Observer** — принимает события: `onNext` на каждый элемент, в конце `onComplete` или `onError`.
- **Observable** — источник этих событий.
- **Disposable** — то, чем подписку можно отменить.

Observable холодный: внутри лежит функция-источник, и она запускается заново на каждую
подписку. Операторы не делают работу сразу — они оборачивают предыдущий Observable в новый, и
получается цепочка, которая стартует только при `subscribe`.

Главная часть — **SafeObserver**, в него заворачивается любая подписка. Он держит контракт
(после `onError`/`onComplete` вниз уже ничего не уходит, терминал ровно один), сам является
`Disposable` и потокобезопасен.

Операторы:

- **map** — применяет функцию к каждому элементу (исключение уйдёт в `onError`);
- **filter** — пропускает только подходящие элементы;
- **flatMap** — каждый элемент превращает в новый Observable и сливает их в один поток

## Schedulers

Scheduler — обёртка над пулом потоков с методом `execute`.

- **io()** — CachedThreadPool, число потоков растёт по надобности. Для блокирующих задач (сеть,
  диск, база), где потоки много ждут.
- **computation()** — FixedThreadPool на число ядер.
  блокирующие задачи сюда лучше не кидать — займут счётные потоки.
- **single()** — один поток

`subscribeOn` задаёт поток, в котором работает источник (где элементы рождаются), `observeOn` —
поток, где их потом обрабатывают (где потребляются). С `single()` порядок элементов сохраняется
точно. на пуле может перемешаться, но гонок не будет — доставку всё равно сериализует
SafeObserver. Потокам даю имена (RxIO-1, RxSingle-1) — в логах и тестах видно, что поток
реально переключился.

## Тесты

ObservableTest — create/subscribe доставляет всё и завершает. работают map,
filter и их связка, flatMap. ошибка из источника и из map уходит в `onError` (а `onComplete`
после ошибки не зовётся). `dispose` реально обрывает поток.

SchedulerTest — потоки: `subscribeOn(io())` уводит источник в RxIO-поток. `observeOn(single())`
доставляет в одном потоке и не путает порядок. связка subscribeOn + observeOn разводит
производство и потребление по разным потокам. computation() переваривает сотню элементов.
Асинхронные тесты синхронизирую через CountDownLatch, результаты собираю в потокобезопасный
список. Всего 13 тестов.

## Примеры

```java
// map + filter
Observable.just(1, 2, 3, 4, 5, 6)
        .filter(x -> x % 2 == 0)
        .map(x -> "value=" + (x * 10))
        .subscribe(System.out::println);

// flatMap
Observable.just(1, 2, 3)
        .flatMap(x -> Observable.just(x, x * 100))
        .subscribe(System.out::println);

// переключение потоков
Observable.<Integer>create(observer -> {
            observer.onNext(1);
            observer.onComplete();
        })
        .subscribeOn(Schedulers.io())
        .map(x -> x * 2)
        .observeOn(Schedulers.single())
        .subscribe(System.out::println);

// ошибки и отмена
Observable.just(2, 0, 4)
        .map(x -> 100 / x)               // деление на 0 -> onError
        .subscribe(System.out::println, err -> System.out.println("Ошибка: " + err), () -> {});

Disposable d = source.subscribe(System.out::println);
d.dispose();
```
