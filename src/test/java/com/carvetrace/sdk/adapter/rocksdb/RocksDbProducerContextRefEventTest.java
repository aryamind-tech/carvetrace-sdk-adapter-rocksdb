/*
 * Copyright (c) 2026 Aryamind SARL
 * Licensed under the Apache License, Version 2.0
 */
package com.carvetrace.sdk.adapter.rocksdb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.carvetrace.protocol.content.ContentRef;
import com.carvetrace.protocol.event.CarveEvent;
import com.carvetrace.protocol.producer.WriteResult;
import java.io.IOException;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.spec.ECGenParameterSpec;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RocksDbProducerContextRefEventTest {

    private KeyPair kp() throws Exception {
        KeyPairGenerator g = KeyPairGenerator.getInstance("EC");
        g.initialize(new ECGenParameterSpec("secp256r1"));
        return g.generateKeyPair();
    }

    @Test
    void write_ref_event_persists(@TempDir Path tmp) throws Exception {
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("p", 0, tmp, kp())) {
            byte[] contentHash = new byte[32];
            contentHash[0] = (byte) 0xab;
            ContentRef ref = new ContentRef(
                    "s3://bucket/key", contentHash, 1024L, "application/octet-stream");
            WriteResult r = ctx.writeRefEvent(ref, new byte[32], List.of());
            assertInstanceOf(WriteResult.Written.class, r);
            CarveEvent e = ((WriteResult.Written) r).event();
            // payload contains the ContentRef.toString() bytes
            String payload = new String(e.payload());
            assertTrue(payload.contains("s3://bucket/key"));
        }
    }

    @Test
    void write_event_with_event_type_indexed(@TempDir Path tmp) throws Exception {
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("p", 0, tmp, kp())) {
            WriteResult r = ctx.writeEvent(
                    "payload".getBytes(), "payment.processed", new byte[32], List.of());
            assertInstanceOf(WriteResult.Written.class, r);
            // The event-type index is written to the event log under a separate key;
            // verify the primary event was written
            assertEquals(1L, countEventsInIterator(ctx));
        }
    }

    private long countEventsInIterator(RocksDbProducerContext ctx) {
        long n = 0;
        var it = ctx.events();
        while (it.hasNext()) { it.next(); n++; }
        return n;
    }
}
