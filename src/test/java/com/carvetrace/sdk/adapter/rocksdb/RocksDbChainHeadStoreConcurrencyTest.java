/*
 * Copyright (c) 2026 Aryamind SARL
 * Licensed under the Apache License, Version 2.0
 */
package com.carvetrace.sdk.adapter.rocksdb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import com.carvetrace.protocol.event.EventHash;
import com.carvetrace.sdk.persistence.ChainHead;
import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RocksDbChainHeadStoreConcurrencyTest {

    @Test
    void only_one_thread_succeeds_on_concurrent_genesis_cas(@TempDir Path tmp) throws IOException, InterruptedException {
        try (RocksDbChainHeadStore store = new RocksDbChainHeadStore(tmp)) {
            int threads = 16;
            CountDownLatch start = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(threads);
            AtomicInteger successes = new AtomicInteger();
            for (int i = 0; i < threads; i++) {
                final int seq = i;
                new Thread(() -> {
                    try {
                        start.await();
                        byte[] h = new byte[32];
                        h[0] = (byte) seq;
                        ChainHead candidate = new ChainHead(new EventHash(h), 0, 100L + seq);
                        if (store.compareAndSwap("p", 0, ChainHead.GENESIS, candidate)) {
                            successes.incrementAndGet();
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        done.countDown();
                    }
                }).start();
            }
            start.countDown();
            done.await();
            assertEquals(1, successes.get(), "exactly one thread wins under RocksDB synchronized CAS");
        }
    }
}
