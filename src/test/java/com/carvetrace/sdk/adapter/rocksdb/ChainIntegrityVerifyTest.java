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
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ChainIntegrityVerifyTest {

    @Test
    void replay_chain_integrity_genesis_to_head(@TempDir Path tmp) throws Exception {
        KeyPairGenerator g = KeyPairGenerator.getInstance("EC");
        g.initialize(new ECGenParameterSpec("secp256r1"));
        KeyPair kp = g.generateKeyPair();

        EventHash[] producedHashes = new EventHash[20];
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("p", 0, tmp, kp)) {
            for (int i = 0; i < 20; i++) {
                WriteResult r = ctx.writeEvent(("e" + i).getBytes(), new byte[32], List.of());
                producedHashes[i] = ((WriteResult.Written) r).event().hash();
            }
        }

        // Replay + verify chain integrity: each event's parent should match prior's hash
        try (RocksDbProducerContext audit = new RocksDbProducerContext("p", 0, tmp, kp)) {
            EventHash expectedParent = EventHash.GENESIS;
            int i = 0;
            var it = audit.events();
            while (it.hasNext()) {
                CarveEvent ev = it.next();
                assertEquals(expectedParent, ev.parentHash(),
                        "event " + i + " parent_hash must equal predecessor's hash");
                expectedParent = ev.hash();
                i++;
            }
            assertEquals(20, i, "20 events walked");
        }
    }

    @Test
    void replay_hlc_is_monotonic(@TempDir Path tmp) throws Exception {
        KeyPairGenerator g = KeyPairGenerator.getInstance("EC");
        g.initialize(new ECGenParameterSpec("secp256r1"));
        KeyPair kp = g.generateKeyPair();

        try (RocksDbProducerContext ctx = new RocksDbProducerContext("p", 0, tmp, kp)) {
            for (int i = 0; i < 15; i++) {
                ctx.writeEvent(("e" + i).getBytes(), new byte[32], List.of());
            }
        }
        try (RocksDbProducerContext audit = new RocksDbProducerContext("p", 0, tmp, kp)) {
            long priorHlc = 0;
            var it = audit.events();
            while (it.hasNext()) {
                CarveEvent ev = it.next();
                assertTrue(ev.hlc() > priorHlc, "HLC monotonically increases on replay");
                priorHlc = ev.hlc();
            }
        }
    }

    @Test
    void replay_signature_present_on_every_event(@TempDir Path tmp) throws Exception {
        KeyPairGenerator g = KeyPairGenerator.getInstance("EC");
        g.initialize(new ECGenParameterSpec("secp256r1"));
        KeyPair kp = g.generateKeyPair();

        // Produce 5 events
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("p", 0, tmp, kp)) {
            for (int i = 0; i < 5; i++) {
                CarveEvent e = ((WriteResult.Written) ctx.writeEvent(("e" + i).getBytes(),
                        new byte[32], List.of())).event();
                assertTrue(e.producerSignature().length > 0,
                        "every signed event must carry a non-empty signature");
            }
        }
    }
}
