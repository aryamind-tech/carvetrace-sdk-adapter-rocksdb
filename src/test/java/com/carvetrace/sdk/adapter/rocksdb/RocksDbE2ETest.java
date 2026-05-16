/*
 * Copyright (c) 2026 Aryamind SARL
 * Licensed under the Apache License, Version 2.0
 */
package com.carvetrace.sdk.adapter.rocksdb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.carvetrace.protocol.event.CarveEvent;
import com.carvetrace.protocol.event.EventHash;
import com.carvetrace.protocol.producer.WriteResult;
import java.io.IOException;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.spec.ECGenParameterSpec;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RocksDbE2ETest {

    @Test
    void hundred_event_chain_replay(@TempDir Path tmp) throws Exception {
        KeyPairGenerator g = KeyPairGenerator.getInstance("EC");
        g.initialize(new ECGenParameterSpec("secp256r1"));
        KeyPair kp = g.generateKeyPair();

        // Phase 1: produce 100 events
        List<EventHash> producedHashes = new ArrayList<>();
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("e2e", 0, tmp, kp)) {
            for (int i = 0; i < 100; i++) {
                WriteResult r = ctx.writeEvent(("event-" + i).getBytes(), new byte[32], List.of());
                producedHashes.add(((WriteResult.Written) r).event().hash());
            }
        }

        // Phase 2: reopen the context, verify head matches last produced hash
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("e2e", 0, tmp, kp)) {
            assertEquals(producedHashes.get(99), ctx.currentHead(),
                    "reopened context head equals last produced hash");
            // Iterate events back
            Iterator<CarveEvent> it = ctx.events();
            int count = 0;
            while (it.hasNext()) {
                it.next();
                count++;
            }
            assertTrue(count >= 100, "iterator returns at least 100 events; got " + count);
        }
    }

    @Test
    void event_log_persists_payloads(@TempDir Path tmp) throws Exception {
        KeyPairGenerator g = KeyPairGenerator.getInstance("EC");
        g.initialize(new ECGenParameterSpec("secp256r1"));
        KeyPair kp = g.generateKeyPair();
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("plog", 0, tmp, kp)) {
            ctx.writeEvent("alpha".getBytes(), new byte[32], List.of());
            ctx.writeEvent("beta".getBytes(), new byte[32], List.of());
            ctx.writeEvent("gamma".getBytes(), new byte[32], List.of());
        }
        // Reopen + read
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("plog", 0, tmp, kp)) {
            List<String> payloads = new ArrayList<>();
            ctx.events().forEachRemaining(e -> payloads.add(new String(e.payload())));
            assertEquals(3, payloads.size());
            assertEquals("alpha", payloads.get(0));
            assertEquals("beta", payloads.get(1));
            assertEquals("gamma", payloads.get(2));
        }
    }
}
