package com.example.scheduler.support;

import org.testcontainers.containers.GenericContainer;

/** One Redis container per test JVM. */
public final class RedisTestSupport {

    private static final GenericContainer<?> CONTAINER = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    private RedisTestSupport() {
    }

    public static synchronized GenericContainer<?> container() {
        if (!CONTAINER.isRunning()) {
            CONTAINER.start();
        }
        return CONTAINER;
    }
}
