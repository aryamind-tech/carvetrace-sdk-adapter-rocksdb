/*
 * Copyright (c) 2026 Aryamind SARL
 * Licensed under the Apache License, Version 2.0
 */
package com.carvetrace.sdk.adapter.rocksdb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.carvetrace.protocol.event.CarveEvent;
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
import org.rocksdb.RocksIterator;

/**
 * Phase D.2 — payload-field side-index writer tests.
 *
 * <p>Two contracts under audit :
 *
 * <ol>
 *   <li><b>Atomicity</b> : index puts ride in the same {@link org.rocksdb.WriteBatch} as the
 *       payload + idem-index. Either everything visible or nothing visible (RocksDB engine
 *       guarantee). Tested indirectly : after a successful write, both the payload AND the
 *       expected {@code idx:} keys must be present.
 *   <li><b>Cross-impl invariant</b> : the event preimage / hash / signature MUST NOT depend on
 *       the injected extractor. Same (producer, payload, schemaHash, hlc) input → same event
 *       hash regardless of whether an extractor is wired or not. The Python / WASM verifier
 *       reads the chain envelope, not the {@code idx:} keys ; they don't see the index at all.
 * </ol>
 */
class RocksDbProducerContextPayloadFieldIndexTest {

    private static KeyPair kp;
    private static final byte[] SCHEMA_HASH = new byte[32];

    static {
        // Deterministic-ish schemaHash for the tests : 0x01..0x20.
        for (int i = 0; i < 32; i++) SCHEMA_HASH[i] = (byte) (i + 1);
    }

    @BeforeAll
    static void setup() throws Exception {
        KeyPairGenerator g = KeyPairGenerator.getInstance("EC");
        g.initialize(new ECGenParameterSpec("secp256r1"));
        kp = g.generateKeyPair();
    }

    @Test
    void no_op_extractor_writes_zero_idx_keys(@TempDir Path tmp) throws IOException {
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("p", 0, tmp, kp)) {
            // Default is NO_OP — pre-D.2 byte-identical behaviour.
            WriteResult result = ctx.writeEvent("payload-1".getBytes(), SCHEMA_HASH, List.of());
            assertTrue(result instanceof WriteResult.Written);
        }
        // Re-open the events DB read-only and assert NO key under the idx: prefix exists.
        assertEquals(0, countKeysWithPrefix(tmp, "idx:"));
    }

    @Test
    void wired_extractor_writes_one_idx_key_per_index_entry(@TempDir Path tmp) throws IOException {
        IndexableFieldExtractor twoFields =
                (schema, payload) ->
                        List.of(
                                new IndexableFieldExtractor.IndexEntry("model_id", "Bart-MNLI"),
                                new IndexableFieldExtractor.IndexEntry("decision", "GOOD FIT"));
        WriteResult result;
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("p", 0, tmp, kp)) {
            ctx.setPayloadFieldExtractor(twoFields);
            result = ctx.writeEvent("payload-2".getBytes(), SCHEMA_HASH, List.of());
        }
        assertTrue(result instanceof WriteResult.Written);
        CarveEvent ev = ((WriteResult.Written) result).event();
        // Two index keys ; both lowercased on the value segment.
        String schemaHex = HexFormat.of().formatHex(SCHEMA_HASH);
        String hashHex = HexFormat.of().formatHex(ev.hash().toByteArray());
        String expectedModelKey =
                "idx:" + schemaHex + ":model_id:bart-mnli:" + ev.hlc() + ":" + hashHex;
        String expectedDecisionKey =
                "idx:" + schemaHex + ":decision:good fit:" + ev.hlc() + ":" + hashHex;
        List<String> idxKeys = listKeysWithPrefix(tmp, "idx:");
        assertEquals(2, idxKeys.size(), "expected exactly 2 idx: keys, got " + idxKeys);
        assertTrue(idxKeys.contains(expectedModelKey), "model_id key missing : " + idxKeys);
        assertTrue(idxKeys.contains(expectedDecisionKey), "decision key missing : " + idxKeys);
    }

    @Test
    void wired_extractor_does_not_change_event_preimage_path(@TempDir Path tmp) throws IOException {
        // The preimage = HashComputer.preimage(parent, hlc, schemaHash, fingerprint, payload,
        // intended). The extractor enters NONE of these inputs ; index writes are metadata-only.
        // Concrete test : write the same payload twice in two contexts — one with NO_OP, one with
        // a wired extractor. Both produce events whose preimage inputs are identical (we can't
        // compare hashes directly across runs because hlc advances, but we can compare the
        // observable bytes that enter the preimage : payload, schemaHash, fingerprint, intended).
        byte[] payload = "hash-invariance-check".getBytes();
        CarveEvent eventNoOp;
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("p", 0, tmp, kp)) {
            WriteResult r = ctx.writeEvent(payload, SCHEMA_HASH, List.of());
            eventNoOp = ((WriteResult.Written) r).event();
        }
        // Spawn a separate context to avoid HLC drift contamination from the first write.
        Path tmp2 = java.nio.file.Files.createTempDirectory("ct-d2-");
        try {
            IndexableFieldExtractor extractor =
                    (schema, p) ->
                            List.of(new IndexableFieldExtractor.IndexEntry("model_id", "Bart"));
            try (RocksDbProducerContext ctx = new RocksDbProducerContext("p", 0, tmp2, kp)) {
                ctx.setPayloadFieldExtractor(extractor);
                WriteResult r = ctx.writeEvent(payload, SCHEMA_HASH, List.of());
                CarveEvent eventWithExtractor = ((WriteResult.Written) r).event();
                // Inputs that enter the preimage are byte-identical.
                assertEquals(
                        HexFormat.of().formatHex(payload),
                        HexFormat.of().formatHex(eventWithExtractor.payload()),
                        "payload bytes preserved");
                assertEquals(
                        HexFormat.of().formatHex(SCHEMA_HASH),
                        HexFormat.of().formatHex(eventWithExtractor.schemaHash()),
                        "schemaHash bytes preserved");
                assertEquals(
                        HexFormat.of().formatHex(eventNoOp.producerKeyFingerprint()),
                        HexFormat.of().formatHex(eventWithExtractor.producerKeyFingerprint()),
                        "producer fingerprint preserved (extractor must NOT touch identity)");
                assertEquals(
                        eventNoOp.intendedAfter().size(),
                        eventWithExtractor.intendedAfter().size(),
                        "intendedAfter preserved (extractor must NOT touch causal links)");
                assertNotNull(eventWithExtractor.hash());
                assertEquals(32, eventWithExtractor.hash().toByteArray().length);
            }
        } finally {
            deleteRecursive(tmp2);
        }
    }

    @Test
    void extractor_throwing_breaks_write_and_chain_state_stays_clean(@TempDir Path tmp)
            throws IOException {
        IndexableFieldExtractor broken =
                (schema, payload) -> {
                    throw new RuntimeException("simulated extractor failure");
                };
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("p", 0, tmp, kp)) {
            ctx.setPayloadFieldExtractor(broken);
            try {
                ctx.writeEvent("payload".getBytes(), SCHEMA_HASH, List.of());
                fail("expected IOException");
            } catch (IOException expected) {
                assertTrue(
                        expected.getMessage().contains("payload-field extractor threw"),
                        "wrong message : " + expected.getMessage());
            }
        }
        // Verify : no events written, no idx: keys, chain state unchanged.
        assertEquals(0, countKeysWithPrefix(tmp, "idx:"));
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("p", 0, tmp, kp)) {
            assertFalse(ctx.events().hasNext());
        }
    }

    @Test
    void empty_index_entries_writes_payload_but_no_idx(@TempDir Path tmp) throws IOException {
        // An extractor that recognises the schema but returns no fields (e.g. all fields empty)
        // must still write the payload normally — only the idx: keys are skipped.
        IndexableFieldExtractor noFields = (schema, payload) -> List.of();
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("p", 0, tmp, kp)) {
            ctx.setPayloadFieldExtractor(noFields);
            ctx.writeEvent("payload".getBytes(), SCHEMA_HASH, List.of());
        }
        assertEquals(0, countKeysWithPrefix(tmp, "idx:"));
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("p", 0, tmp, kp)) {
            assertTrue(ctx.events().hasNext());
        }
    }

    @Test
    void backfill_indexes_pre_existing_events(@TempDir Path tmp) throws IOException {
        // Write 3 events with NO_OP first (pre-D.2-equivalent state — no idx: keys).
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("p", 0, tmp, kp)) {
            ctx.writeEvent("p1".getBytes(), SCHEMA_HASH, List.of());
            ctx.writeEvent("p2".getBytes(), SCHEMA_HASH, List.of());
            ctx.writeEvent("p3".getBytes(), SCHEMA_HASH, List.of());
        }
        assertEquals(0, countKeysWithPrefix(tmp, "idx:"), "no idx: keys before backfill");
        // Now backfill with an extractor that emits 1 entry per event.
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("p", 0, tmp, kp)) {
            assertFalse(ctx.hasAnyPayloadFieldIndexEntry(), "index empty before backfill");
            long indexed =
                    ctx.backfillPayloadFieldIndex(
                            (schema, payload) ->
                                    List.of(
                                            new IndexableFieldExtractor.IndexEntry(
                                                    "model_id", "Bart")));
            assertEquals(3, indexed, "3 events indexed");
            assertTrue(ctx.hasAnyPayloadFieldIndexEntry(), "index populated");
        }
        assertEquals(3, countKeysWithPrefix(tmp, "idx:"), "1 idx: key per event");
    }

    @Test
    void backfill_is_idempotent(@TempDir Path tmp) throws IOException {
        IndexableFieldExtractor extractor =
                (schema, payload) ->
                        List.of(new IndexableFieldExtractor.IndexEntry("model_id", "Bart"));
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("p", 0, tmp, kp)) {
            ctx.writeEvent("p1".getBytes(), SCHEMA_HASH, List.of());
            ctx.writeEvent("p2".getBytes(), SCHEMA_HASH, List.of());
            long first = ctx.backfillPayloadFieldIndex(extractor);
            long second = ctx.backfillPayloadFieldIndex(extractor);
            assertEquals(2, first);
            assertEquals(2, second);
        }
        // Same number of keys after two passes — overwriting with identical values is a no-op.
        assertEquals(2, countKeysWithPrefix(tmp, "idx:"));
    }

    @Test
    void backfill_skips_events_with_no_extracted_fields(@TempDir Path tmp) throws IOException {
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("p", 0, tmp, kp)) {
            ctx.writeEvent("p1".getBytes(), SCHEMA_HASH, List.of());
            ctx.writeEvent("p2".getBytes(), new byte[32], List.of());
            // Extractor only knows SCHEMA_HASH ; the second event has the zero schemaHash.
            long indexed =
                    ctx.backfillPayloadFieldIndex(
                            (schema, payload) -> {
                                if (java.util.Arrays.equals(schema, SCHEMA_HASH)) {
                                    return List.of(
                                            new IndexableFieldExtractor.IndexEntry("model_id", "X"));
                                }
                                return List.of();
                            });
            assertEquals(1, indexed, "only the SCHEMA_HASH event indexed");
        }
        assertEquals(1, countKeysWithPrefix(tmp, "idx:"));
    }

    @Test
    void setting_null_extractor_resets_to_NO_OP(@TempDir Path tmp) throws IOException {
        IndexableFieldExtractor wired =
                (schema, payload) ->
                        List.of(new IndexableFieldExtractor.IndexEntry("model_id", "x"));
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("p", 0, tmp, kp)) {
            ctx.setPayloadFieldExtractor(wired);
            ctx.writeEvent("first".getBytes(), SCHEMA_HASH, List.of());
            assertEquals(1, countKeysWithPrefix(tmp, "idx:"), "first write indexed");
            ctx.setPayloadFieldExtractor(null);
            ctx.writeEvent("second".getBytes(), SCHEMA_HASH, List.of());
            // No additional idx: key — null setter reverted to NO_OP.
            assertEquals(1, countKeysWithPrefix(tmp, "idx:"), "second write skipped index");
        }
    }

    // --- helpers ---

    private static int countKeysWithPrefix(Path dataDir, String prefix) throws IOException {
        return listKeysWithPrefix(dataDir, prefix).size();
    }

    private static List<String> listKeysWithPrefix(Path dataDir, String prefix) throws IOException {
        Path eventsDir = dataDir.resolve("events");
        Options options = new Options().setCreateIfMissing(false);
        try (RocksDB db = RocksDB.openReadOnly(options, eventsDir.toString())) {
            byte[] prefixBytes = prefix.getBytes(StandardCharsets.UTF_8);
            List<String> out = new java.util.ArrayList<>();
            try (RocksIterator it = db.newIterator()) {
                it.seek(prefixBytes);
                while (it.isValid()) {
                    byte[] key = it.key();
                    if (key.length < prefixBytes.length) break;
                    boolean match = true;
                    for (int i = 0; i < prefixBytes.length; i++) {
                        if (key[i] != prefixBytes[i]) {
                            match = false;
                            break;
                        }
                    }
                    if (!match) break;
                    out.add(new String(key, StandardCharsets.UTF_8));
                    it.next();
                }
            }
            return out;
        } catch (org.rocksdb.RocksDBException e) {
            throw new IOException("test reader failed", e);
        } finally {
            options.close();
        }
    }

    private static void deleteRecursive(Path dir) throws IOException {
        if (!java.nio.file.Files.exists(dir)) return;
        try (var s = java.nio.file.Files.walk(dir)) {
            s.sorted(java.util.Comparator.reverseOrder())
                    .forEach(
                            p -> {
                                try {
                                    java.nio.file.Files.delete(p);
                                } catch (IOException ignored) {
                                }
                            });
        }
    }
}
