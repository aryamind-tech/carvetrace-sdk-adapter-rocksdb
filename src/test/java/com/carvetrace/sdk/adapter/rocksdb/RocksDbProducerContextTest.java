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
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RocksDbProducerContextTest {

    private static KeyPair keyPair;

    @BeforeAll
    static void generateKey() throws NoSuchAlgorithmException, java.security.InvalidAlgorithmParameterException {
        KeyPairGenerator g = KeyPairGenerator.getInstance("EC");
        g.initialize(new ECGenParameterSpec("secp256r1"));
        keyPair = g.generateKeyPair();
    }

    @Test
    void initial_head_is_genesis(@TempDir Path tmp) throws IOException {
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("payments", 0, tmp, keyPair)) {
            assertEquals(EventHash.GENESIS, ctx.currentHead());
        }
    }

    @Test
    void write_event_advances_head(@TempDir Path tmp) throws IOException {
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("payments", 0, tmp, keyPair)) {
            byte[] schema = new byte[32];
            WriteResult r = ctx.writeEvent("hello".getBytes(), schema, List.of());
            assertInstanceOf(WriteResult.Written.class, r);
            CarveEvent event = ((WriteResult.Written) r).event();
            assertNotEquals(EventHash.GENESIS, event.hash());
            assertEquals(EventHash.GENESIS, event.parentHash());
            assertEquals(event.hash(), ctx.currentHead());
        }
    }

    @Test
    void chain_extends_correctly(@TempDir Path tmp) throws IOException {
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("payments", 0, tmp, keyPair)) {
            byte[] schema = new byte[32];
            CarveEvent e1 = ((WriteResult.Written) ctx.writeEvent("a".getBytes(), schema, List.of())).event();
            CarveEvent e2 = ((WriteResult.Written) ctx.writeEvent("b".getBytes(), schema, List.of())).event();
            CarveEvent e3 = ((WriteResult.Written) ctx.writeEvent("c".getBytes(), schema, List.of())).event();
            assertEquals(EventHash.GENESIS, e1.parentHash());
            assertEquals(e1.hash(), e2.parentHash());
            assertEquals(e2.hash(), e3.parentHash());
            assertTrue(e1.hlc() < e2.hlc());
            assertTrue(e2.hlc() < e3.hlc());
        }
    }

    @Test
    void hlc_is_monotonic_across_restarts(@TempDir Path tmp) throws IOException {
        long firstHlc;
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("payments", 0, tmp, keyPair)) {
            CarveEvent e = ((WriteResult.Written) ctx.writeEvent("x".getBytes(), new byte[32], List.of())).event();
            firstHlc = e.hlc();
        }
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("payments", 0, tmp, keyPair)) {
            CarveEvent e = ((WriteResult.Written) ctx.writeEvent("y".getBytes(), new byte[32], List.of())).event();
            assertTrue(e.hlc() > firstHlc, "HLC strictly increases across restarts");
        }
    }

    @Test
    void signature_is_present(@TempDir Path tmp) throws IOException {
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("payments", 0, tmp, keyPair)) {
            CarveEvent e = ((WriteResult.Written) ctx.writeEvent("p".getBytes(), new byte[32], List.of())).event();
            assertTrue(e.producerSignature().length > 0, "signature must be non-empty");
        }
    }

    @Test
    void multiple_producers_isolated(@TempDir Path tmp) throws IOException {
        try (RocksDbProducerContext a = new RocksDbProducerContext("payments", 0, tmp.resolve("a"), keyPair);
             RocksDbProducerContext b = new RocksDbProducerContext("audits", 0, tmp.resolve("b"), keyPair)) {
            CarveEvent ea = ((WriteResult.Written) a.writeEvent("pay".getBytes(), new byte[32], List.of())).event();
            CarveEvent eb = ((WriteResult.Written) b.writeEvent("aud".getBytes(), new byte[32], List.of())).event();
            assertNotEquals(ea.hash(), eb.hash());
            assertEquals(ea.hash(), a.currentHead());
            assertEquals(eb.hash(), b.currentHead());
        }
    }
}
