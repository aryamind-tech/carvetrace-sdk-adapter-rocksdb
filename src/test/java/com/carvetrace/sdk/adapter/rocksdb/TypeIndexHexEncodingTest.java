/*
 * Copyright (c) 2026 Aryamind SARL
 * Licensed under the Apache License, Version 2.0
 */
package com.carvetrace.sdk.adapter.rocksdb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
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

/**
 * Pins the v0.1.2 fix for Issue 12.5 — type-index keys MUST encode the event hash as
 * lowercase hex, not via the v0.1 ISO_8859_1 → UTF-8 round-trip that produced unstable
 * bytes for any high-bit byte in the hash.
 */
class TypeIndexHexEncodingTest {

    private static KeyPair kp;

    @BeforeAll
    static void setup() throws Exception {
        KeyPairGenerator g = KeyPairGenerator.getInstance("EC");
        g.initialize(new ECGenParameterSpec("secp256r1"));
        kp = g.generateKeyPair();
    }

    @Test
    void type_index_key_uses_hex_encoding(@TempDir Path tmp) throws Exception {
        CarveEvent ev;
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("p", 0, tmp, kp)) {
            WriteResult r = ctx.writeEvent(
                    "payload-1".getBytes(),
                    "payment.processed",
                    new byte[32],
                    List.of(),
                    null);
            assertTrue(r instanceof WriteResult.Written);
            ev = ((WriteResult.Written) r).event();
        }
        // Re-open RocksDB read-only + walk to find the type-index key.
        org.rocksdb.RocksDB.loadLibrary();
        try (org.rocksdb.Options opts = new org.rocksdb.Options().setCreateIfMissing(false);
                org.rocksdb.RocksDB db = org.rocksdb.RocksDB.openReadOnly(
                        opts, tmp.resolve("events").toString());
                org.rocksdb.RocksIterator it = db.newIterator()) {
            String expectedHex = HexFormat.of().formatHex(ev.hash().toByteArray());
            String found = null;
            it.seekToFirst();
            while (it.isValid()) {
                String key = new String(it.key(), StandardCharsets.UTF_8);
                if (key.startsWith("type:payment.processed:" + ev.hlc() + ":")) {
                    found = key;
                    break;
                }
                it.next();
            }
            assertNotNull(found, "no type-index key found");
            assertTrue(found.endsWith(expectedHex),
                    "type-index key MUST end with hex(hash) — got: " + found);
            assertEquals(64, expectedHex.length());
        }
    }

    @Test
    void type_index_keys_are_round_trip_stable(@TempDir Path tmp) throws Exception {
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("p", 0, tmp, kp)) {
            for (int i = 0; i < 10; i++) {
                ctx.writeEvent(("e-" + i).getBytes(), "tx", new byte[32], List.of(), null);
            }
        }
        org.rocksdb.RocksDB.loadLibrary();
        int typeKeysSeen = 0;
        try (org.rocksdb.Options opts = new org.rocksdb.Options().setCreateIfMissing(false);
                org.rocksdb.RocksDB db = org.rocksdb.RocksDB.openReadOnly(
                        opts, tmp.resolve("events").toString());
                org.rocksdb.RocksIterator it = db.newIterator()) {
            it.seekToFirst();
            while (it.isValid()) {
                String key = new String(it.key(), StandardCharsets.UTF_8);
                if (key.startsWith("type:")) {
                    typeKeysSeen++;
                    String suffix = key.substring(key.lastIndexOf(':') + 1);
                    assertEquals(64, suffix.length(),
                            "type-index hash suffix MUST be 64 hex chars ; got: " + key);
                    HexFormat.of().parseHex(suffix);
                }
                it.next();
            }
        }
        assertEquals(10, typeKeysSeen, "expected one type-index entry per write");
    }
}
