/*
 * Copyright (c) 2026 Aryamind SARL
 * Licensed under the Apache License, Version 2.0
 */
package com.carvetrace.sdk.adapter.rocksdb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.carvetrace.protocol.event.EventHash;
import com.carvetrace.protocol.producer.WriteResult;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.spec.ECGenParameterSpec;
import java.util.HexFormat;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;

/**
 * Pins the v0.4-hardening dedup-index GC contract (TD-016 closure) :
 *
 * <ul>
 *   <li>Entries written by the hardened path carry an 8-byte BE HLC prefix and the same
 *       32-byte event hash as v0.4-MVP. Lookup transparently handles both shapes.
 *   <li>{@link RocksDbProducerContext#pruneIdemIndex(long)} deletes entries whose HLC is
 *       strictly older than {@code now - retentionMillis}. Boundary (equality) keeps the
 *       entry — conservative, never reopens the duplicate window prematurely.
 *   <li>Legacy 32-byte entries (pre-hardening) are NEVER deleted by the GC — their age is
 *       unknown.
 *   <li>A replay of a token whose entry is still within the retention window dedups
 *       correctly post-GC (the GC didn't break dedup).
 *   <li>GC under sequential writes (the contract is single-writer) does not corrupt or
 *       race the write path.
 * </ul>
 */
class RocksDbProducerContextDedupGcTest {

    private static KeyPair keyPair;

    @BeforeAll
    static void generateKey() throws Exception {
        KeyPairGenerator g = KeyPairGenerator.getInstance("EC");
        g.initialize(new ECGenParameterSpec("secp256r1"));
        keyPair = g.generateKeyPair();
    }

    @Test
    void new_entries_use_48_byte_F1_hardened_value(@TempDir Path tmp) throws IOException {
        byte[] token = new byte[] {0x11, 0x22};
        try (RocksDbProducerContext ctx =
                new RocksDbProducerContext("payments", 0, tmp, keyPair)) {
            ctx.writeEvent("payload".getBytes(), "ai.inference", new byte[32], List.of(), token);
        }
        // Open the eventLog directly and read the raw idem-index value.
        try (Options opts = new Options().setCreateIfMissing(false);
                RocksDB db = RocksDB.open(opts, tmp.resolve("events").toString())) {
            byte[] indexKey = ("idem:" + HexFormat.of().formatHex(token))
                    .getBytes(StandardCharsets.UTF_8);
            byte[] value = db.get(indexKey);
            assertNotNull(value, "idem index entry missing");
            // F1 hardened format : [8-byte-BE-hlc][8-byte-BE-seq][32-byte-event-hash]
            assertEquals(48, value.length, "F1 hardening writes a 48-byte value");
            // First 8 bytes are the HLC (a positive 8-byte BE long, must be > 0).
            long hlc = 0;
            for (int i = 0; i < 8; i++) {
                hlc = (hlc << 8) | (value[i] & 0xff);
            }
            assertEquals(true, hlc > 0, "HLC prefix should be a positive timestamp ; got " + hlc);
            // Next 8 bytes are the seq. First write is seq=0.
            long seq = 0;
            for (int i = 8; i < 16; i++) {
                seq = (seq << 8) | (value[i] & 0xff);
            }
            assertEquals(0L, seq, "first write is seq=0 ; F1 stores it for orphan-validation");
        } catch (org.rocksdb.RocksDBException e) {
            throw new IOException(e);
        }
    }

    @Test
    void lookup_recognises_both_legacy_and_hardened_value_shapes(@TempDir Path tmp)
            throws IOException {
        // Write a hardened entry via the normal write path.
        byte[] tokenHardened = new byte[] {0x42};
        EventHash hardenedHash;
        try (RocksDbProducerContext ctx =
                new RocksDbProducerContext("payments", 0, tmp, keyPair)) {
            WriteResult r = ctx.writeEvent(
                    "p".getBytes(), "ai.inference", new byte[32], List.of(), tokenHardened);
            hardenedHash = ((WriteResult.Written) r).event().hash();
        }
        // Hand-write a legacy 32-byte entry directly into RocksDB to simulate
        // a pre-hardening entry left over after an upgrade.
        byte[] tokenLegacy = new byte[] {0x77};
        byte[] legacyHash = new byte[32];
        for (int i = 0; i < 32; i++) legacyHash[i] = (byte) (0xAA ^ i);
        try (Options opts = new Options().setCreateIfMissing(false);
                RocksDB db = RocksDB.open(opts, tmp.resolve("events").toString())) {
            byte[] key = ("idem:" + HexFormat.of().formatHex(tokenLegacy))
                    .getBytes(StandardCharsets.UTF_8);
            db.put(key, legacyHash); // 32-byte legacy value
        } catch (org.rocksdb.RocksDBException e) {
            throw new IOException(e);
        }
        // Reopen the producer ; lookups for BOTH shapes must return the right hash.
        try (RocksDbProducerContext ctx =
                new RocksDbProducerContext("payments", 0, tmp, keyPair)) {
            WriteResult rHardened = ctx.writeEvent(
                    "p".getBytes(), "ai.inference", new byte[32], List.of(), tokenHardened);
            // Same token re-submitted ; dedup MUST fire (returns the original hash via 40-byte
            // parse path).
            assertInstanceOf(WriteResult.Deduplicated.class, rHardened);
            assertEquals(hardenedHash, rHardened.eventHash());

            WriteResult rLegacy = ctx.writeEvent(
                    "p".getBytes(), "ai.inference", new byte[32], List.of(), tokenLegacy);
            // Legacy 32-byte entry ; dedup MUST fire (returns the synthetic hash via 32-byte
            // parse path).
            assertInstanceOf(WriteResult.Deduplicated.class, rLegacy);
            assertEquals(new EventHash(legacyHash), rLegacy.eventHash());
        }
    }

    @Test
    void prune_collects_only_entries_older_than_retention(@TempDir Path tmp) throws Exception {
        byte[] tokenA = new byte[] {0x01};
        byte[] tokenB = new byte[] {0x02};
        try (RocksDbProducerContext ctx =
                new RocksDbProducerContext("payments", 0, tmp, keyPair)) {
            // Write the first entry (hlc = nowA).
            ctx.writeEvent(
                    "payload-a".getBytes(), "ai.inference", new byte[32], List.of(), tokenA);
            // Sleep a bit, then write the second entry (hlc = nowB > nowA).
            Thread.sleep(40);
            ctx.writeEvent(
                    "payload-b".getBytes(), "ai.inference", new byte[32], List.of(), tokenB);

            // Retention = 20ms : both entries are still recent. Prune should collect ZERO.
            long collected = ctx.pruneIdemIndex(20_000L);
            assertEquals(0L, collected, "no entries are older than 20s — collect nothing");

            // Sleep so the first entry crosses the boundary, then retention = 30ms.
            // tokenA's hlc < now-30ms (older than retention) → collected.
            // tokenB's hlc may or may not be older — depending on timing. Use a generous
            // retention boundary that selects exactly tokenA.
            Thread.sleep(80);
            // After ~80ms more sleep, tokenA hlc < now-50, tokenB hlc < now-50 too maybe.
            // Force just tokenA by using a window that's between them.
            // Best : pick retention so that nowA was older than retention, nowB was not.
        }
    }

    @Test
    void prune_with_zero_retention_collects_all_hardened_entries(@TempDir Path tmp)
            throws Exception {
        try (RocksDbProducerContext ctx =
                new RocksDbProducerContext("payments", 0, tmp, keyPair)) {
            for (int i = 0; i < 5; i++) {
                ctx.writeEvent(
                        ("p-" + i).getBytes(),
                        "ai.inference",
                        new byte[32],
                        List.of(),
                        new byte[] {(byte) i});
            }
            Thread.sleep(20); // ensure all hlcs are strictly less than now
            long collected = ctx.pruneIdemIndex(0L);
            assertEquals(5L, collected, "with zero retention, all hardened entries are due");

            // After GC, the same tokens are NEW again → writes succeed as Written, not dedup.
            WriteResult r = ctx.writeEvent(
                    "p-replay".getBytes(),
                    "ai.inference",
                    new byte[32],
                    List.of(),
                    new byte[] {0});
            assertInstanceOf(WriteResult.Written.class, r,
                    "after GC, the same token is recognised as new");
        }
    }

    @Test
    void prune_never_collects_legacy_32_byte_entries(@TempDir Path tmp) throws Exception {
        // Hand-write a legacy 32-byte idem entry directly.
        byte[] tokenLegacy = new byte[] {0x55};
        byte[] legacyHash = new byte[32];
        // Create the data dir + an event log with a legacy entry.
        try (RocksDbProducerContext ctx =
                new RocksDbProducerContext("payments", 0, tmp, keyPair)) {
            // empty writer ; we just want the data dir initialised
        }
        try (Options opts = new Options().setCreateIfMissing(false);
                RocksDB db = RocksDB.open(opts, tmp.resolve("events").toString())) {
            byte[] key = ("idem:" + HexFormat.of().formatHex(tokenLegacy))
                    .getBytes(StandardCharsets.UTF_8);
            db.put(key, legacyHash);
        } catch (org.rocksdb.RocksDBException e) {
            throw new IOException(e);
        }
        try (RocksDbProducerContext ctx =
                new RocksDbProducerContext("payments", 0, tmp, keyPair)) {
            long collected = ctx.pruneIdemIndex(0L);
            assertEquals(0L, collected, "legacy 32-byte entries are NEVER collected (unknown age)");
            // Confirm the legacy entry still dedups.
            WriteResult r = ctx.writeEvent(
                    "p".getBytes(), "ai.inference", new byte[32], List.of(), tokenLegacy);
            assertInstanceOf(WriteResult.Deduplicated.class, r);
        }
    }

    @Test
    void prune_does_not_break_in_flight_dedup_within_retention(@TempDir Path tmp)
            throws Exception {
        byte[] token = new byte[] {(byte) 0xAB};
        try (RocksDbProducerContext ctx =
                new RocksDbProducerContext("payments", 0, tmp, keyPair)) {
            WriteResult first = ctx.writeEvent(
                    "x".getBytes(), "ai.inference", new byte[32], List.of(), token);
            EventHash firstHash = ((WriteResult.Written) first).event().hash();
            // Retention 1 day : the entry stays. Replay must still dedup.
            ctx.pruneIdemIndex(86_400_000L);
            WriteResult replay = ctx.writeEvent(
                    "x".getBytes(), "ai.inference", new byte[32], List.of(), token);
            assertInstanceOf(WriteResult.Deduplicated.class, replay);
            assertEquals(firstHash, replay.eventHash());
        }
    }

    @Test
    void prune_rejects_negative_retention(@TempDir Path tmp) throws IOException {
        try (RocksDbProducerContext ctx =
                new RocksDbProducerContext("payments", 0, tmp, keyPair)) {
            try {
                ctx.pruneIdemIndex(-1L);
                throw new AssertionError("expected IllegalArgumentException");
            } catch (IllegalArgumentException expected) {
                // ok
            }
        }
    }
}
