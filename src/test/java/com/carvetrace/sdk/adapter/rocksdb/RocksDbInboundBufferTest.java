/*
 * Copyright (c) 2026 Aryamind SARL
 * Licensed under the Apache License, Version 2.0
 */
package com.carvetrace.sdk.adapter.rocksdb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.carvetrace.sdk.ingestion.InboundBufferFullException;
import com.carvetrace.sdk.ingestion.InboundBufferFullPolicy;
import com.carvetrace.sdk.ingestion.ProducerInboundRecord;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Pins the {@link RocksDbInboundBuffer} contract :
 *
 * <ul>
 *   <li>FIFO delivery order matches enqueue order.
 *   <li>Pending count tracks enqueue / commit progress.
 *   <li>Records survive restart (durable FIFO + cursor state).
 *   <li>Committed records are removed from durable storage and free capacity.
 *   <li>Bounded REJECT policy throws when capacity is reached.
 *   <li>Bounded BLOCK policy waits and resumes once capacity frees.
 * </ul>
 *
 * <p>The dedup-on-redrain integration test (the critical service-mode correctness pin) lives in
 * {@link RocksDbBufferDedupIntegrationTest} so it can exercise the real
 * {@link RocksDbProducerContext} writeEvent path alongside the buffer.
 */
class RocksDbInboundBufferTest {

    private static ProducerInboundRecord rec(String payload, String token, int recordIdx) {
        return new ProducerInboundRecord(
                payload.getBytes(),
                "ai.inference",
                new byte[32],
                List.of(),
                token.getBytes(),
                "endpoint-rec-" + recordIdx);
    }

    @Test
    void fifo_delivery_order_matches_enqueue_order(@TempDir Path tmp) throws Exception {
        List<String> delivered = new ArrayList<>();
        CountDownLatch latch = new CountDownLatch(5);
        try (RocksDbInboundBuffer buf =
                new RocksDbInboundBuffer(tmp, 100, InboundBufferFullPolicy.REJECT)) {
            for (int i = 0; i < 5; i++) {
                buf.enqueue(rec("p-" + i, "t-" + i, i));
            }
            assertEquals(5, buf.pending());
            Thread drainer = drainerThread(buf, r -> {
                delivered.add(new String(r.payload()));
                buf.commitDurable(r.sourcePosition());
                latch.countDown();
            });
            drainer.start();
            assertTrue(latch.await(2, TimeUnit.SECONDS), "5 records delivered within 2s");
            buf.close();
            drainer.join(2000);
            assertEquals(List.of("p-0", "p-1", "p-2", "p-3", "p-4"), delivered);
            assertEquals(0, buf.pending(), "all records committed and freed");
        }
    }

    @Test
    void records_survive_restart_resume_at_committed_cursor(@TempDir Path tmp) throws Exception {
        // Session 1 : enqueue 5, drain 3 with commit, leave 2 pending uncommitted.
        try (RocksDbInboundBuffer buf =
                new RocksDbInboundBuffer(tmp, 100, InboundBufferFullPolicy.REJECT)) {
            for (int i = 0; i < 5; i++) {
                buf.enqueue(rec("p-" + i, "t-" + i, i));
            }
            int[] count = {0};
            CountDownLatch latch = new CountDownLatch(3);
            Thread drainer = drainerThread(buf, r -> {
                count[0]++;
                if (count[0] <= 3) {
                    buf.commitDurable(r.sourcePosition());
                }
                latch.countDown();
            });
            drainer.start();
            assertTrue(latch.await(2, TimeUnit.SECONDS));
            buf.close();
            drainer.join(2000);
        }
        // Session 2 : reopen ; expect 2 pending (the un-committed records 3 and 4),
        // delivered in order on a fresh drain.
        List<String> delivered = new ArrayList<>();
        try (RocksDbInboundBuffer buf =
                new RocksDbInboundBuffer(tmp, 100, InboundBufferFullPolicy.REJECT)) {
            assertEquals(2, buf.pending(), "uncommitted records survive close+reopen");
            CountDownLatch latch = new CountDownLatch(2);
            Thread drainer = drainerThread(buf, r -> {
                delivered.add(new String(r.payload()));
                buf.commitDurable(r.sourcePosition());
                latch.countDown();
            });
            drainer.start();
            assertTrue(latch.await(2, TimeUnit.SECONDS));
            buf.close();
            drainer.join(2000);
        }
        assertEquals(List.of("p-3", "p-4"), delivered, "resumes at committed cursor +1");
    }

    @Test
    void reject_policy_throws_when_at_capacity(@TempDir Path tmp) throws Exception {
        try (RocksDbInboundBuffer buf =
                new RocksDbInboundBuffer(tmp, 2, InboundBufferFullPolicy.REJECT)) {
            buf.enqueue(rec("a", "ta", 0));
            buf.enqueue(rec("b", "tb", 1));
            InboundBufferFullException ex =
                    assertThrows(
                            InboundBufferFullException.class,
                            () -> buf.enqueue(rec("c", "tc", 2)));
            assertTrue(ex.getMessage().contains("2/2"),
                    "exception reports pending/capacity ; got: " + ex.getMessage());
            assertEquals(2, buf.pending(), "rejected record not stored");
        }
    }

    @Test
    void block_policy_waits_and_resumes_after_commit(@TempDir Path tmp) throws Exception {
        try (RocksDbInboundBuffer buf =
                new RocksDbInboundBuffer(tmp, 2, InboundBufferFullPolicy.BLOCK)) {
            buf.enqueue(rec("a", "ta", 0));
            buf.enqueue(rec("b", "tb", 1));
            assertEquals(2, buf.pending());

            // Start a thread that will try to enqueue a third record — should block.
            AtomicReference<Long> enqueuedAt = new AtomicReference<>();
            CountDownLatch threadStarted = new CountDownLatch(1);
            Thread enqueuer = new Thread(() -> {
                threadStarted.countDown();
                try {
                    buf.enqueue(rec("c", "tc", 2));
                    enqueuedAt.set(System.nanoTime());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            enqueuer.start();
            assertTrue(threadStarted.await(1, TimeUnit.SECONDS));
            // The enqueuer is now blocked. After 100ms it should still be blocked.
            Thread.sleep(100);
            assertTrue(enqueuer.isAlive(), "BLOCK policy keeps enqueuer waiting");

            // Drain + commit one record, then the enqueuer should unblock.
            CountDownLatch deliveredOne = new CountDownLatch(1);
            Thread drainer = drainerThread(buf, r -> {
                buf.commitDurable(r.sourcePosition());
                deliveredOne.countDown();
            });
            drainer.start();
            assertTrue(deliveredOne.await(2, TimeUnit.SECONDS));

            // Enqueuer should now complete.
            enqueuer.join(2000);
            assertTrue(enqueuedAt.get() != null, "enqueuer completed after commit freed capacity");

            buf.close();
            drainer.join(2000);
        }
    }

    @Test
    void close_releases_block_with_interrupted_exception(@TempDir Path tmp) throws Exception {
        try (RocksDbInboundBuffer buf =
                new RocksDbInboundBuffer(tmp, 1, InboundBufferFullPolicy.BLOCK)) {
            buf.enqueue(rec("a", "ta", 0));
            AtomicReference<Throwable> caught = new AtomicReference<>();
            CountDownLatch started = new CountDownLatch(1);
            Thread enqueuer = new Thread(() -> {
                started.countDown();
                try {
                    buf.enqueue(rec("b", "tb", 1));
                } catch (Throwable t) {
                    caught.set(t);
                }
            });
            enqueuer.start();
            assertTrue(started.await(1, TimeUnit.SECONDS));
            Thread.sleep(100); // let the enqueuer block
            buf.close();
            enqueuer.join(2000);
            assertTrue(caught.get() instanceof InterruptedException,
                    "close() during BLOCK MUST surface InterruptedException ; got: "
                            + caught.get());
        }
    }

    @Test
    void commit_is_idempotent(@TempDir Path tmp) throws Exception {
        try (RocksDbInboundBuffer buf =
                new RocksDbInboundBuffer(tmp, 10, InboundBufferFullPolicy.REJECT)) {
            buf.enqueue(rec("a", "ta", 0));
            List<String> positions = Collections.synchronizedList(new ArrayList<>());
            CountDownLatch delivered = new CountDownLatch(1);
            Thread drainer = drainerThread(buf, r -> {
                positions.add(r.sourcePosition());
                delivered.countDown();
            });
            drainer.start();
            assertTrue(delivered.await(2, TimeUnit.SECONDS));
            String pos = positions.get(0);
            buf.commitDurable(pos);
            buf.commitDurable(pos); // second call — must be a no-op, not throw
            assertEquals(0, buf.pending());
            buf.close();
            drainer.join(2000);
        }
    }

    private static Thread drainerThread(
            RocksDbInboundBuffer buf,
            java.util.function.Consumer<ProducerInboundRecord> callback) {
        Thread t = new Thread(() -> buf.drain(callback));
        t.setDaemon(true);
        return t;
    }
}
