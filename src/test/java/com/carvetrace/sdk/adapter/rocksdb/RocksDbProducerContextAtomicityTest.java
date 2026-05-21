/*
 * Copyright (c) 2026 Aryamind SARL
 * Licensed under the Apache License, Version 2.0
 */
package com.carvetrace.sdk.adapter.rocksdb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.carvetrace.protocol.event.CarveEvent;
import com.carvetrace.protocol.event.EventHash;
import com.carvetrace.protocol.producer.WriteResult;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.spec.ECGenParameterSpec;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;

/**
 * Pins the F1 chain-head-vs-payload atomicity contract — TD-017 closure.
 *
 * <p>F1 reverses the write ordering inside {@code doWriteInternalUntimed} :
 *
 * <pre>{@code
 *   pre-F1 :  CAS head    →  WriteBatch payload+idem (sync)  →  envelope put
 *   F1     :  WriteBatch payload+idem (sync)  →  envelope put (sync)  →  CAS head
 * }</pre>
 *
 * <p>The crash window between any step and the head CAS used to leave a dangling head ;
 * F1 leaves an orphan at {@code seq=nextSeq} instead, invisible to readers (bounded by
 * {@code head.producerSeq()}) and overwritten by the next successful write. The
 * idem-index value format extends to 48 bytes
 * ({@code [hlc][seq][hash]}) so the dedup gate can REJECT lookups whose stored seq
 * exceeds head — closing the phantom-hash wrinkle that simple ordering reversal would
 * otherwise have introduced.
 *
 * <p>Two corruptions closed (the operator's vigilance pin) :
 *
 * <ol>
 *   <li><strong>Dangling head</strong> (pre-F1 TD-017) — addressed by ordering reversal +
 *       events() head-bound.
 *   <li><strong>Phantom idem-hash</strong> (the F1 wrinkle) — addressed by 48-byte value
 *       format + seq-validation on lookup.
 * </ol>
 *
 * <p>Plus the negative pins :
 *
 * <ul>
 *   <li>Legitimate dedup still works (write+rewrite same token returns Deduplicated +
 *       original hash) — seq-validation does not break the normal dedup path.
 *   <li>Backward-compatibility : 40-byte H3 legacy entries and 32-byte pre-H3 entries
 *       continue to dedup as before (no seq, no validation, returned as-is).
 * </ul>
 */
class RocksDbProducerContextAtomicityTest {

    private static KeyPair keyPair;

    @BeforeAll
    static void generateKey() throws Exception {
        KeyPairGenerator g = KeyPairGenerator.getInstance("EC");
        g.initialize(new ECGenParameterSpec("secp256r1"));
        keyPair = g.generateKeyPair();
    }

    // ---------------------------------------------------------------------------------
    // PRIMARY F1 CORRECTNESS PINS — the two corruptions closed.
    // ---------------------------------------------------------------------------------

    @Test
    void orphan_idem_entry_past_head_is_rejected_by_lookup(@TempDir Path tmp) throws Exception {
        // THE F1 phantom-hash closure pin. Scenario : a crash between WriteBatch (idem-index
        // written with seq=N+1) and head CAS (still at N). On restart, the idem-index has
        // an entry pointing at the orphan event at seq=N+1. A retry with the same token
        // MUST NOT return that orphan hash via Deduplicated — that hash is unreachable from
        // head and a downstream caller (e.g. H2 inference→oversight correlation) would
        // propagate it and the verifier would fail at audit. F1's seq-validation closes it :
        // storedSeq > head.producerSeq() → return null → caller re-writes.
        byte[] token = new byte[] {(byte) 0xC0, (byte) 0x01};
        EventHash firstRealHash;
        try (RocksDbProducerContext ctx =
                new RocksDbProducerContext("payments", 0, tmp, keyPair)) {
            // One legitimate write at seq=0 → head advances to 0.
            WriteResult r = ctx.writeEvent(
                    "first".getBytes(), "ai.inference", new byte[32], List.of(), new byte[] {0});
            firstRealHash = ((WriteResult.Written) r).event().hash();
        }
        // Hand-write a 48-byte orphan idem entry pointing at seq=99 (way past head=0).
        // Hash is bogus — it MUST NOT make it back to the caller.
        byte[] orphanHash = new byte[32];
        for (int i = 0; i < 32; i++) orphanHash[i] = (byte) (0xDE);
        try (Options opts = new Options().setCreateIfMissing(false);
                RocksDB db = RocksDB.open(opts, tmp.resolve("events").toString())) {
            byte[] indexKey = ("idem:" + HexFormat.of().formatHex(token))
                    .getBytes(StandardCharsets.UTF_8);
            byte[] value = new byte[48];
            // hlc = something plausible (non-zero so it survives HLC-age GC long enough)
            long fakeHlc = System.currentTimeMillis();
            for (int i = 7; i >= 0; i--) {
                value[i] = (byte) (fakeHlc & 0xff);
                fakeHlc >>>= 8;
            }
            long orphanSeq = 99L;
            for (int i = 15; i >= 8; i--) {
                value[i] = (byte) (orphanSeq & 0xff);
                orphanSeq >>>= 8;
            }
            System.arraycopy(orphanHash, 0, value, 16, 32);
            db.put(indexKey, value);
        } catch (org.rocksdb.RocksDBException e) {
            throw new IOException(e);
        }
        // Reopen ; retry writeEvent with the same token.
        try (RocksDbProducerContext ctx =
                new RocksDbProducerContext("payments", 0, tmp, keyPair)) {
            WriteResult r = ctx.writeEvent(
                    "retry".getBytes(), "ai.inference", new byte[32], List.of(), token);
            // MUST be Written, NOT Deduplicated. The orphan idem entry was rejected by
            // the seq-validation (storedSeq=99 > head=0).
            assertInstanceOf(WriteResult.Written.class, r,
                    "retry MUST re-write — the orphan idem entry (seq=99 > head=0) was "
                            + "rejected, so dedup returned null and the writer proceeded normally");
            EventHash newHash = ((WriteResult.Written) r).event().hash();
            assertNotEquals(orphanHash, newHash.toByteArray(),
                    "the new event hash MUST NOT be the orphan's bogus hash");
            assertNotEquals(firstRealHash, newHash,
                    "the new event hash MUST NOT be the first legitimate event's hash either");
        }
    }

    @Test
    void orphan_envelope_past_head_invisible_to_events_iterator(@TempDir Path tmp) throws Exception {
        // F1 ordering means a crash between envelope.put and head CAS leaves an envelope
        // at seq=N+1 while head is still at N. events() iteration MUST NOT return that
        // orphan — it isn't part of the published chain. Verifier walks built on top of
        // events() would otherwise see a "ghost" event and reject the chain or compute
        // bogus chain hashes.
        try (RocksDbProducerContext ctx =
                new RocksDbProducerContext("payments", 0, tmp, keyPair)) {
            // 3 legitimate events → head at seq=2.
            for (int i = 0; i < 3; i++) {
                ctx.writeEvent(("p" + i).getBytes(), "ai.inference", new byte[32], List.of(),
                        new byte[] {(byte) i});
            }
        }
        // Hand-write a fake envelope at seq=5 — way past head.
        byte[] fakeEnvelope;
        {
            EventHash fakeHash = new EventHash(new byte[32]);
            byte[] fingerprint = new byte[32];
            CarveEvent fakeEvent = new CarveEvent(
                    fakeHash, EventHash.GENESIS, 999L, new byte[32], fingerprint,
                    "orphan-payload".getBytes(), new byte[] {0}, List.of());
            fakeEnvelope = CarveEventEnvelopeCodec.encode(fakeEvent);
        }
        try (Options opts = new Options().setCreateIfMissing(false);
                RocksDB db = RocksDB.open(opts, tmp.resolve("envelopes").toString())) {
            byte[] key = makeEventKey(5L);
            db.put(key, fakeEnvelope);
        } catch (org.rocksdb.RocksDBException e) {
            throw new IOException(e);
        }
        // events() MUST return only 3 events (head.producerSeq()=2 → seq 0,1,2).
        try (RocksDbProducerContext ctx =
                new RocksDbProducerContext("payments", 0, tmp, keyPair)) {
            int count = 0;
            for (Iterator<CarveEvent> it = ctx.events(); it.hasNext(); ) {
                it.next();
                count++;
            }
            assertEquals(3, count,
                    "events() MUST bound iteration at head.producerSeq() ; orphan envelope at "
                            + "seq=5 (way past head=2) must NOT be returned");
        }
    }

    @Test
    void orphan_payload_overwritten_by_next_legitimate_write(@TempDir Path tmp) throws Exception {
        // F1 self-healing : a crashed write leaves an orphan at seq=nextSeq. The NEXT
        // successful writeEvent computes the SAME seq key (head hasn't moved) and overwrites
        // the orphan via the WriteBatch. After the overwrite + head CAS, the chain is
        // consistent and the orphan is gone.
        try (RocksDbProducerContext ctx =
                new RocksDbProducerContext("payments", 0, tmp, keyPair)) {
            ctx.writeEvent(
                    "first".getBytes(), "ai.inference", new byte[32], List.of(), new byte[] {1});
            // head now at seq=0
        }
        // Hand-write an orphan payload+envelope at seq=1 (nextSeq the next write would use).
        byte[] orphanPayload = "ORPHAN-DO-NOT-RETURN".getBytes();
        byte[] orphanEnvelope;
        {
            EventHash orphanHash = new EventHash(new byte[32]); // bogus 32-zero hash
            CarveEvent orphanEvent = new CarveEvent(
                    orphanHash, EventHash.GENESIS, 9999L, new byte[32], new byte[32],
                    orphanPayload, new byte[] {0}, List.of());
            orphanEnvelope = CarveEventEnvelopeCodec.encode(orphanEvent);
        }
        try (Options opts = new Options().setCreateIfMissing(false);
                RocksDB events = RocksDB.open(opts, tmp.resolve("events").toString())) {
            events.put(makeEventKey(1L), orphanPayload);
        } catch (org.rocksdb.RocksDBException e) {
            throw new IOException(e);
        }
        try (Options opts = new Options().setCreateIfMissing(false);
                RocksDB envs = RocksDB.open(opts, tmp.resolve("envelopes").toString())) {
            envs.put(makeEventKey(1L), orphanEnvelope);
        } catch (org.rocksdb.RocksDBException e) {
            throw new IOException(e);
        }
        // Open producer + verify the orphan is invisible (head still 0, iterator bounded).
        try (RocksDbProducerContext ctx =
                new RocksDbProducerContext("payments", 0, tmp, keyPair)) {
            int countBefore = countEvents(ctx);
            assertEquals(1, countBefore,
                    "orphan at seq=1 invisible while head still at seq=0");
            // Now do a legitimate write. It should compute nextSeq=1 and overwrite the orphan.
            WriteResult r = ctx.writeEvent(
                    "legitimate-second".getBytes(),
                    "ai.inference",
                    new byte[32],
                    List.of(),
                    new byte[] {2});
            assertInstanceOf(WriteResult.Written.class, r);
            // After the write : head at seq=1, events() returns 2 events, neither is the orphan.
            int countAfter = countEvents(ctx);
            assertEquals(2, countAfter, "head now at seq=1 — both events visible");
            // Walk events ; the second event's payload must be "legitimate-second", NOT
            // "ORPHAN-DO-NOT-RETURN". The orphan was overwritten.
            List<String> payloads = new ArrayList<>();
            for (Iterator<CarveEvent> it = ctx.events(); it.hasNext(); ) {
                payloads.add(new String(it.next().payload()));
            }
            assertEquals("first", payloads.get(0));
            assertEquals("legitimate-second", payloads.get(1),
                    "the orphan payload was overwritten by the legitimate write at the same seq");
        }
    }

    // ---------------------------------------------------------------------------------
    // LEGITIMATE-DEDUP-PRESERVED — seq-validation must not break the normal dedup path.
    // ---------------------------------------------------------------------------------

    @Test
    void legitimate_dedup_within_head_still_returns_Deduplicated(@TempDir Path tmp)
            throws Exception {
        // The mirror of the phantom-hash pin : a NORMAL dedup (token committed up to head,
        // then replayed) MUST still return Deduplicated. The seq-validation accepts when
        // storedSeq <= head.producerSeq() — the entry is reachable, the hash is legitimate.
        byte[] token = new byte[] {(byte) 0x77};
        try (RocksDbProducerContext ctx =
                new RocksDbProducerContext("payments", 0, tmp, keyPair)) {
            WriteResult first = ctx.writeEvent(
                    "payload".getBytes(), "ai.inference", new byte[32], List.of(), token);
            assertInstanceOf(WriteResult.Written.class, first);
            EventHash firstHash = ((WriteResult.Written) first).event().hash();

            // Same token replayed AFTER head advanced to cover the entry. MUST dedup.
            WriteResult retry = ctx.writeEvent(
                    "payload".getBytes(), "ai.inference", new byte[32], List.of(), token);
            assertInstanceOf(WriteResult.Deduplicated.class, retry,
                    "legitimate dedup (storedSeq <= head.producerSeq()) must still fire");
            assertEquals(firstHash, retry.eventHash(),
                    "Deduplicated returns the original event hash unchanged");
        }
    }

    @Test
    void legitimate_dedup_survives_close_reopen(@TempDir Path tmp) throws Exception {
        // Mirror of the Phase 0 restart-survival test, now under F1. A token written and
        // committed (head advanced) MUST dedup correctly on retry after a clean
        // close+reopen — the seq-validation reads the persisted head value and sees the
        // stored seq is reachable.
        byte[] token = new byte[] {(byte) 0x88};
        EventHash firstHash;
        try (RocksDbProducerContext ctx =
                new RocksDbProducerContext("payments", 0, tmp, keyPair)) {
            WriteResult r = ctx.writeEvent(
                    "x".getBytes(), "ai.inference", new byte[32], List.of(), token);
            firstHash = ((WriteResult.Written) r).event().hash();
        }
        try (RocksDbProducerContext ctx =
                new RocksDbProducerContext("payments", 0, tmp, keyPair)) {
            WriteResult retry = ctx.writeEvent(
                    "x".getBytes(), "ai.inference", new byte[32], List.of(), token);
            assertInstanceOf(WriteResult.Deduplicated.class, retry);
            assertEquals(firstHash, retry.eventHash());
        }
    }

    // ---------------------------------------------------------------------------------
    // BACKWARD COMPAT — 40-byte (H3) and 32-byte (pre-H3) legacy idem entries still work.
    // ---------------------------------------------------------------------------------

    @Test
    void legacy_40_byte_H3_entries_continue_to_dedup_as_before(@TempDir Path tmp) throws Exception {
        // A chain that was written under H3 (40-byte values, pre-F1 ordering) MUST continue
        // to dedup correctly after the F1 upgrade. The 40-byte values have no seq stored ;
        // the lookup returns the hash as-is without seq-validation. Pre-F1 ordering was
        // CAS-then-WriteBatch with payload+idem atomic, so 40-byte entries CANNOT be from
        // crashed writes (no phantom-hash risk for legacy entries).
        byte[] token = new byte[] {(byte) 0x4A};
        byte[] legacyHash = new byte[32];
        for (int i = 0; i < 32; i++) legacyHash[i] = (byte) (0x40 + i);
        // Create the data dir first.
        try (RocksDbProducerContext ctx =
                new RocksDbProducerContext("payments", 0, tmp, keyPair)) {
            ctx.writeEvent(
                    "seed".getBytes(), "ai.inference", new byte[32], List.of(),
                    new byte[] {0x01});
        }
        // Hand-write the 40-byte H3 entry directly.
        try (Options opts = new Options().setCreateIfMissing(false);
                RocksDB db = RocksDB.open(opts, tmp.resolve("events").toString())) {
            byte[] key = ("idem:" + HexFormat.of().formatHex(token))
                    .getBytes(StandardCharsets.UTF_8);
            byte[] value = new byte[40];
            long hlc = 1234567890L;
            for (int i = 7; i >= 0; i--) {
                value[i] = (byte) (hlc & 0xff);
                hlc >>>= 8;
            }
            System.arraycopy(legacyHash, 0, value, 8, 32);
            db.put(key, value);
        } catch (org.rocksdb.RocksDBException e) {
            throw new IOException(e);
        }
        try (RocksDbProducerContext ctx =
                new RocksDbProducerContext("payments", 0, tmp, keyPair)) {
            WriteResult r = ctx.writeEvent(
                    "p".getBytes(), "ai.inference", new byte[32], List.of(), token);
            assertInstanceOf(WriteResult.Deduplicated.class, r,
                    "40-byte H3 legacy entry must continue to dedup (no seq to validate)");
            assertEquals(new EventHash(legacyHash), r.eventHash(),
                    "lookup returns the legacy hash unchanged");
        }
    }

    @Test
    void legacy_32_byte_preH3_entries_continue_to_dedup_as_before(@TempDir Path tmp)
            throws Exception {
        byte[] token = new byte[] {(byte) 0x32};
        byte[] legacyHash = new byte[32];
        for (int i = 0; i < 32; i++) legacyHash[i] = (byte) (0x32 + i);
        try (RocksDbProducerContext ctx =
                new RocksDbProducerContext("payments", 0, tmp, keyPair)) {
            ctx.writeEvent(
                    "seed".getBytes(), "ai.inference", new byte[32], List.of(),
                    new byte[] {0x01});
        }
        try (Options opts = new Options().setCreateIfMissing(false);
                RocksDB db = RocksDB.open(opts, tmp.resolve("events").toString())) {
            byte[] key = ("idem:" + HexFormat.of().formatHex(token))
                    .getBytes(StandardCharsets.UTF_8);
            db.put(key, legacyHash); // 32-byte pre-H3 entry (the bytes ARE the hash)
        } catch (org.rocksdb.RocksDBException e) {
            throw new IOException(e);
        }
        try (RocksDbProducerContext ctx =
                new RocksDbProducerContext("payments", 0, tmp, keyPair)) {
            WriteResult r = ctx.writeEvent(
                    "p".getBytes(), "ai.inference", new byte[32], List.of(), token);
            assertInstanceOf(WriteResult.Deduplicated.class, r,
                    "32-byte pre-H3 legacy entry must continue to dedup as before");
            assertEquals(new EventHash(legacyHash), r.eventHash());
        }
    }

    // ---------------------------------------------------------------------------------
    // helpers
    // ---------------------------------------------------------------------------------

    private static int countEvents(RocksDbProducerContext ctx) {
        int n = 0;
        for (Iterator<CarveEvent> it = ctx.events(); it.hasNext(); ) {
            it.next();
            n++;
        }
        return n;
    }

    /** Replicates RocksDbProducerContext.makeEventKey ; private to that class, so we mirror. */
    private static byte[] makeEventKey(long seq) {
        byte[] key = new byte[16];
        for (int i = 15; i >= 0; i--) {
            key[i] = (byte) (seq & 0xff);
            seq >>>= 8;
        }
        return key;
    }

    @SuppressWarnings("unused")
    private static void touchUnusedImports() {
        // keeps the static analysis happy about assertNotNull / assertNull imports if some
        // test cases drop them.
        assertNotNull(null != null ? new Object() : new Object());
        assertNull(null);
    }
}
