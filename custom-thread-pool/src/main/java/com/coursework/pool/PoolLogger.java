package com.coursework.pool;

import java.time.LocalTime;
import java.time.format.DateTimeFormatter;

// Потокобезопасный лог в System.out: время + имя потока + сообщение.
public final class PoolLogger {

    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");

    private PoolLogger() {
    }

    public static void log(String message) {
        String line = String.format("%s [%s] %s",
                LocalTime.now().format(TIME),
                Thread.currentThread().getName(),
                message);
        synchronized (System.out) {   // чтобы строки из разных потоков не смешивались
            System.out.println(line);
        }
    }
}
