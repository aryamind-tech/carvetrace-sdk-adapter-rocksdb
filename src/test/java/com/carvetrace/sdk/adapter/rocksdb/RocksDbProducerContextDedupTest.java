/*
 * Copyright (c) 2026 Aryamind SARL
 * Licensed under the Apache License, Version 2.0
 */
package com.carvetrace.sdk.adapter.rocksdb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.carvetrace.protocol.event.CarveEvent;
import com.carvetrace.protocol.event.EventHash;
import com.carvetrace.protocol.producer.WriteResult;
import java.io.IOException;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.NoSuchAlgorithmException;
import java.security.spec.ECGenParameterSpec;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Pins the v0.4 service-mode dedup-gate contract on {@link RocksDbProducerContext}.
 *
 * <p>Contract under test :
 * <ul>
 *   <li><strong>Same token N times → 1 event on chain, N-1 Deduplicated returns.</strong></li>
 *   <li><strong>Different tokens → N distinct events (no false-positive dedup).</strong></li>
 *   <li><strong>Concurrent same-token writes</strong> → exactly one Written, the rest
 *       Deduplicated, no exceptions, no two events on the chain. The {@code synchronized}
 *       contract on {@code writeEvent} serialises these calls.</li>
 *   <li><strong>Null / zero-length token skips the gate</strong> — two tokenless writes MUST
 *       yield two distinct events on the chain. This corner-case test prevents a regression
 *       that would collapse all tokenless events into one phantom dedup hit.</li>
 * </ul>
 *
 * <p>Test 3 (restart survival) lives in {@link ChainReplayEndToEndTest} so it sits alongside
 * the other end-to-end restart tests.
 */
class RocksDbProducerContextDedupTest {

    private static KeyPair keyPair;

    @BeforeAll
    static void generateKey()
            throws NoSuchAlgorithmException, java.security.InvalidAlgorithmParameterException {
        KeyPairGenerator g = KeyPairGenerator.getInstance("EC");
        g.initialize(new ECGenParameterSpec("secp256r1"));
        keyPair = g.generateKeyPair();
    }

    @Test
    void same_token_three_times_yields_one_event_and_two_deduplicated(@TempDir Path tmp)
            throws IOException {
        byte[] token = new byte[] {0x42, 0x43};
        try (RocksDbProducerContext ctx =
                new RocksDbProducerContext("payments", 0, tmp, keyPair)) {
            WriteResult r1 = ctx.writeEvent(
                    "payload".getBytes(), "ai.inference", new byte[32], List.of(), token);
            WriteResult r2 = ctx.writeEvent(
                    "payload".getBytes(), "ai.inference", new byte[32], List.of(), token);
            WriteResult r3 = ctx.writeEvent(
                    "payload".getBytes(), "ai.inference", new byte[32], List.of(), token);

            assertInstanceOf(WriteResult.Written.class, r1);
            assertInstanceOf(WriteResult.Deduplicated.class, r2);
            assertInstanceOf(WriteResult.Deduplicated.class, r3);

            assertEquals(r1.eventHash(), r2.eventHash(),
                    "second call with same token returns the original event hash");
            assertEquals(r1.eventHash(), r3.eventHash(),
                    "third call with same token returns the original event hash");

            assertEquals(1, countEvents(ctx),
                    "only 1 event was appended to the chain despite 3 writeEvent calls");
        }
    }

    @Test
    void different_tokens_yield_distinct_events(@TempDir Path tmp) throws IOException {
        try (RocksDbProducerContext ctx =
                new RocksDbProducerContext("payments", 0, tmp, keyPair)) {
            WriteResult r1 = ctx.writeEvent(
                    "payload".getBytes(), "ai.inference", new byte[32], List.of(),
                    new byte[] {0x01});
            WriteResult r2 = ctx.writeEvent(
                    "payload".getBytes(), "ai.inference", new byte[32], List.of(),
                    new byte[] {0x02});
            WriteResult r3 = ctx.writeEvent(
                    "payload".getBytes(), "ai.inference", new byte[32], List.of(),
                    new byte[] {0x03});

            assertInstanceOf(WriteResult.Written.class, r1);
            assertInstanceOf(WriteResult.Written.class, r2);
            assertInstanceOf(WriteResult.Written.class, r3);

            assertNotEquals(r1.eventHash(), r2.eventHash(),
                    "distinct tokens MUST yield distinct event hashes (different HLC / parent)");
            assertNotEquals(r2.eventHash(), r3.eventHash());
            assertNotEquals(r1.eventHash(), r3.eventHash());

            assertEquals(3, countEvents(ctx),
                    "all 3 events were appended to the chain (no false-positive dedup)");
        }
    }

    @Test
    void concurrent_same_token_one_winner_no_duplicates(@TempDir Path tmp) throws Exception {
        byte[] token = new byte[] {(byte) 0xFF, (byte) 0xEE};
        int threadCount = 5;
        List<WriteResult> results = Collections.synchronizedList(new ArrayList<>(threadCount));
        List<Exception> errors = Collections.synchronizedList(new ArrayList<>());

        try (RocksDbProducerContext ctx =
                new RocksDbProducerContext("payments", 0, tmp, keyPair)) {
            Thread[] threads = new Thread[threadCount];
            for (int i = 0; i < threadCount; i++) {
                threads[i] = new Thread(() -> {
                    try {
                        WriteResult r = ctx.writeEvent(
                                "payload".getBytes(), "ai.inference", new byte[32], List.of(),
                                token);
                        results.add(r);
                    } catch (Exception e) {
                        errors.add(e);
                    }
                });
            }
            for (Thread t : threads) t.start();
            for (Thread t : threads) t.join();

            assertTrue(errors.isEmpty(),
                    "concurrent writes with the same token must NOT throw; got: " + errors);
            assertEquals(threadCount, results.size(),
                    "every thread returns a WriteResult");

            long written = results.stream().filter(r -> r instanceof WriteResult.Written).count();
            long dedup = results.stream().filter(r -> r instanceof WriteResult.Deduplicated).count();
            assertEquals(1, written, "exactly one thread appends; others dedup");
            assertEquals(threadCount - 1, dedup, "the rest return Deduplicated");

            EventHash hash0 = results.get(0).eventHash();
            for (WriteResult r : results) {
                assertEquals(hash0, r.eventHash(),
                        "all results point at the same canonical event hash");
            }

            assertEquals(1, countEvents(ctx),
                    "only one event on the chain despite " + threadCount + " concurrent writes");
        }
    }

    @Test
    void null_or_empty_token_skips_dedup_yielding_distinct_events(@TempDir Path tmp)
            throws IOException {
        // Corner case : two writes with no token MUST yield two distinct events.
        // Regressing this would collapse every tokenless event into the same idem-index slot
        // (hex("") = "" → "idem:") and silently dedup unrelated events.
        try (RocksDbProducerContext ctx =
                new RocksDbProducerContext("payments", 0, tmp, keyPair)) {
            WriteResult r1 = ctx.writeEvent(
                    "payload".getBytes(), "ai.inference", new byte[32], List.of(), null);
            WriteResult r2 = ctx.writeEvent(
                    "payload".getBytes(), "ai.inference", new byte[32], List.of(), null);
            WriteResult r3 = ctx.writeEvent(
                    "payload".getBytes(), "ai.inference", new byte[32], List.of(), new byte[0]);
            WriteResult r4 = ctx.writeEvent(
                    "payload".getBytes(), "ai.inference", new byte[32], List.of(), new byte[0]);

            assertInstanceOf(WriteResult.Written.class, r1);
            assertInstanceOf(WriteResult.Written.class, r2);
            assertInstanceOf(WriteResult.Written.class, r3);
            assertInstanceOf(WriteResult.Written.class, r4);

            assertNotEquals(r1.eventHash(), r2.eventHash(),
                    "two writes with null token MUST yield distinct event hashes");
            assertNotEquals(r3.eventHash(), r4.eventHash(),
                    "two writes with empty token MUST yield distinct event hashes");

            assertEquals(4, countEvents(ctx),
                    "all 4 tokenless writes appended distinct events");
        }
    }

    private static int countEvents(RocksDbProducerContext ctx) {
        int n = 0;
        for (Iterator<CarveEvent> it = ctx.events(); it.hasNext(); ) {
            it.next();
            n++;
        }
        return n;
    }
}
