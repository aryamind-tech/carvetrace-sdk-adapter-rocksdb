/*
 * Copyright (c) 2026 Aryamind SARL
 * Licensed under the Apache License, Version 2.0
 */
package com.carvetrace.sdk.adapter.rocksdb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.carvetrace.protocol.event.CarveEvent;
import com.carvetrace.protocol.event.EventHash;
import com.carvetrace.protocol.producer.WriteResult;
import com.carvetrace.sdk.ingestion.BufferedProducerEventSource;
import com.carvetrace.sdk.ingestion.InboundBufferFullPolicy;
import com.carvetrace.sdk.ingestion.ProducerEventSource;
import com.carvetrace.sdk.ingestion.ProducerInboundRecord;
import com.carvetrace.sdk.ingestion.ProducerOffsetCommittable;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.spec.ECGenParameterSpec;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * <strong>THE Phase 3 critical correctness pin :</strong> the end-to-end at-least-once + dedup
 * loop survives a crash between writeEvent and the buffer commit. This is the scenario the entire
 * service-mode ingestion contract exists to handle.
 *
 * <p>Pipeline under test :
 *
 * <pre>{@code
 * client → InboundBuffer.enqueue → BufferedProducerEventSource → drain →
 * RocksDbProducerContext.writeEvent (dedup gate) → either Written or Deduplicated
 * }</pre>
 *
 * <p>Scenario : a record is enqueued, the drain delivers it, writeEvent succeeds (Written), THEN
 * the process crashes BEFORE buffer.commitDurable runs. On restart, the buffer still has the
 * record (not committed) ; the drain re-delivers it ; writeEvent's dedup gate recognises the
 * token and returns Deduplicated ; the chain still has ONLY ONE event.
 *
 * <p>This is the entire service-mode correctness contract end-to-end, exercised against real
 * RocksDB storage on both sides. If this passes, the at-least-once + dedup semantic holds.
 */
class RocksDbBufferDedupIntegrationTest {

    @Test
    void redrain_after_crash_before_commit_yields_one_chain_event(
            @TempDir Path bufDir, @TempDir Path chainDir) throws Exception {
        KeyPairGenerator g = KeyPairGenerator.getInstance("EC");
        g.initialize(new ECGenParameterSpec("secp256r1"));
        KeyPair kp = g.generateKeyPair();

        byte[] token = new byte[]{(byte) 0xCA, (byte) 0xFE, (byte) 0xBA, (byte) 0xBE};
        ProducerInboundRecord record = new ProducerInboundRecord(
                "txn-123".getBytes(),
                "ai.inference",
                new byte[32],
                List.of(),
                token,
                "endpoint-req-7");

        EventHash firstHash;

        // SESSION 1 : enqueue, drain, writeEvent → Written. CRASH before commit.
        try (RocksDbInboundBuffer buf =
                        new RocksDbInboundBuffer(bufDir, 100, InboundBufferFullPolicy.REJECT);
                RocksDbProducerContext ctx =
                        new RocksDbProducerContext("payments", 0, chainDir, kp)) {
            buf.enqueue(record);
            assertEquals(1, buf.pending(), "record enqueued + durably stored");

            ProducerEventSource source = new BufferedProducerEventSource(buf);
            CountDownLatch drained = new CountDownLatch(1);
            List<WriteResult> results = new ArrayList<>();

            Thread drainer = new Thread(() -> source.start(r -> {
                try {
                    WriteResult result = ctx.writeEvent(
                            r.payload(), r.eventType(), r.schemaHash(),
                            r.intendedAfter(), r.idempotencyToken());
                    results.add(result);
                    // SIMULATE CRASH : we do NOT call commitDurable here. The buffer keeps the
                    // record pending. Closing the source below will end this drain ; the next
                    // session reopens the buffer and re-delivers.
                    drained.countDown();
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }));
            drainer.setDaemon(true);
            drainer.start();
            assertTrue(drained.await(2, TimeUnit.SECONDS), "drain delivered the record");

            // Verify session 1 saw Written.
            assertEquals(1, results.size());
            WriteResult first = results.get(0);
            assertInstanceOf(WriteResult.Written.class, first,
                    "first writeEvent appended a new event");
            firstHash = first.eventHash();

            source.close();
            drainer.join(2000);
            // CRASH : neither source nor ctx had commitDurable called. The buffer retains
            // the record at offset 0.
        }

        // SESSION 2 : reopen both stores, redrain. The same record is delivered ; the dedup
        // gate recognises the token ; writeEvent returns Deduplicated ; the chain still has
        // exactly ONE event.
        try (RocksDbInboundBuffer buf =
                        new RocksDbInboundBuffer(bufDir, 100, InboundBufferFullPolicy.REJECT);
                RocksDbProducerContext ctx =
                        new RocksDbProducerContext("payments", 0, chainDir, kp)) {
            assertEquals(1, buf.pending(),
                    "buffer retains the un-committed record across the crash");

            BufferedProducerEventSource source = new BufferedProducerEventSource(buf);
            CountDownLatch drained = new CountDownLatch(1);
            List<WriteResult> results = new ArrayList<>();

            Thread drainer = new Thread(() -> source.start(r -> {
                try {
                    WriteResult result = ctx.writeEvent(
                            r.payload(), r.eventType(), r.schemaHash(),
                            r.intendedAfter(), r.idempotencyToken());
                    results.add(result);
                    // This time, we commit (the crash scenario is over).
                    if (source instanceof ProducerOffsetCommittable c) {
                        c.commitDurable(r.sourcePosition());
                    }
                    drained.countDown();
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }));
            drainer.setDaemon(true);
            drainer.start();
            assertTrue(drained.await(2, TimeUnit.SECONDS), "drain re-delivered the record");

            // THE assertion that pins the whole contract :
            assertEquals(1, results.size());
            WriteResult retry = results.get(0);
            assertInstanceOf(WriteResult.Deduplicated.class, retry,
                    "re-drain with same token MUST be Deduplicated, not a second Written");
            assertEquals(firstHash, retry.eventHash(),
                    "Deduplicated points at the original event hash from session 1");

            // The chain has ONE event, not two — the entire point of the dedup gate.
            int chainSize = 0;
            for (Iterator<CarveEvent> it = ctx.events(); it.hasNext(); ) {
                it.next();
                chainSize++;
            }
            assertEquals(1, chainSize,
                    "chain has exactly ONE event after enqueue+crash+redrain+dedup");

            source.close();
            drainer.join(2000);
            assertEquals(0, buf.pending(),
                    "buffer cleared after commit in session 2");
        }
    }
}
