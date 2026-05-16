/*
 * Copyright (c) 2026 Aryamind SARL
 * Licensed under the Apache License, Version 2.0
 */
package com.carvetrace.sdk.adapter.rocksdb;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import com.carvetrace.protocol.event.CarveEvent;
import java.io.IOException;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.spec.ECGenParameterSpec;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RocksDbProducerContextEventsTest {

    private static KeyPair kp;

    @BeforeAll
    static void setup() throws Exception {
        KeyPairGenerator g = KeyPairGenerator.getInstance("EC");
        g.initialize(new ECGenParameterSpec("secp256r1"));
        kp = g.generateKeyPair();
    }

    @Test
    void events_iterator_empty_at_start(@TempDir Path tmp) throws IOException {
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("p", 0, tmp, kp)) {
            assertFalse(ctx.events().hasNext());
        }
    }

    @Test
    void events_iterator_returns_payloads_in_order(@TempDir Path tmp) throws IOException {
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("p", 0, tmp, kp)) {
            for (int i = 0; i < 10; i++) {
                ctx.writeEvent(("event-" + i).getBytes(), new byte[32], List.of());
            }
            List<String> payloads = new ArrayList<>();
            Iterator<CarveEvent> it = ctx.events();
            while (it.hasNext()) {
                payloads.add(new String(it.next().payload()));
            }
            assertEquals(10, payloads.size());
            for (int i = 0; i < 10; i++) {
                assertEquals("event-" + i, payloads.get(i), "ordered by seq");
            }
        }
    }

    @Test
    void producer_key_fingerprint_consistent(@TempDir Path tmp) throws IOException {
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("p", 0, tmp, kp)) {
            byte[] a = ctx.producerKeyFingerprint();
            byte[] b = ctx.producerKeyFingerprint();
            assertArrayEquals(a, b, "fingerprint deterministic");
            assertEquals(32, a.length);
        }
    }

    @Test
    void producer_id_and_shard_id_reflect_construction(@TempDir Path tmp) throws IOException {
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("payments", 7, tmp, kp)) {
            assertEquals("payments", ctx.producerId());
            assertEquals(7, ctx.shardId());
        }
    }
}
