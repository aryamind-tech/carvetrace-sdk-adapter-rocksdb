/*
 * Copyright (c) 2026 Aryamind SARL
 * Licensed under the Apache License, Version 2.0
 */
package com.carvetrace.sdk.adapter.rocksdb;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.carvetrace.protocol.event.CarveEvent;
import com.carvetrace.protocol.event.EventHash;
import com.carvetrace.protocol.producer.WriteResult;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.spec.ECGenParameterSpec;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Regression test for v0.1 Issue 12.1 — {@code RocksDbProducerContext.events()} used to
 * fabricate envelope metadata with zero schemaHash, empty intendedAfter, empty signature, and
 * synthetic HLC. v0.1.1 persists the full {@link CarveEvent} envelope in a sibling
 * {@code dataDir/envelopes/} RocksDB so events() returns the originally-signed values.
 *
 * <p>Each test writes events through {@link RocksDbProducerContext} with non-default fields,
 * then re-opens the context and asserts that {@code events()} returns the SAME values.
 */
class RocksDbEnvelopeReplayFidelityTest {

    private static KeyPair kp;

    @BeforeAll
    static void setup() throws Exception {
        KeyPairGenerator g = KeyPairGenerator.getInstance("EC");
        g.initialize(new ECGenParameterSpec("secp256r1"));
        kp = g.generateKeyPair();
    }

    @Test
    void schemaHash_preserved_across_replay(@TempDir Path tmp) throws IOException {
        byte[] mySchemaHash = new byte[32];
        for (int i = 0; i < 32; i++) mySchemaHash[i] = (byte) (0x10 + i);
        List<EventHash> writtenHashes = new ArrayList<>();
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("p", 0, tmp, kp)) {
            for (int i = 0; i < 5; i++) {
                WriteResult r = ctx.writeEvent(("e" + i).getBytes(), mySchemaHash, List.of());
                writtenHashes.add(((WriteResult.Written) r).event().hash());
            }
        }
        try (RocksDbProducerContext audit = new RocksDbProducerContext("p", 0, tmp, kp)) {
            int i = 0;
            Iterator<CarveEvent> it = audit.events();
            while (it.hasNext()) {
                CarveEvent e = it.next();
                assertArrayEquals(mySchemaHash, e.schemaHash(),
                        "event " + i + " schemaHash MUST match original (envelope replay)");
                i++;
            }
            assertEquals(5, i);
        }
    }

    @Test
    void signature_preserved_across_replay(@TempDir Path tmp) throws IOException {
        List<byte[]> writtenSigs = new ArrayList<>();
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("p", 0, tmp, kp)) {
            for (int i = 0; i < 5; i++) {
                WriteResult r = ctx.writeEvent(("e" + i).getBytes(), new byte[32], List.of());
                writtenSigs.add(((WriteResult.Written) r).event().producerSignature());
            }
        }
        try (RocksDbProducerContext audit = new RocksDbProducerContext("p", 0, tmp, kp)) {
            int i = 0;
            Iterator<CarveEvent> it = audit.events();
            while (it.hasNext()) {
                CarveEvent e = it.next();
                assertArrayEquals(writtenSigs.get(i), e.producerSignature(),
                        "event " + i + " signature MUST match original (envelope replay)");
                assertTrue(e.producerSignature().length > 0,
                        "real signature MUST be non-empty (was empty under v0.1 fakes)");
                i++;
            }
            assertEquals(5, i);
        }
    }

    @Test
    void hash_preserved_across_replay(@TempDir Path tmp) throws IOException {
        List<EventHash> writtenHashes = new ArrayList<>();
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("p", 0, tmp, kp)) {
            for (int i = 0; i < 5; i++) {
                byte[] sh = new byte[32]; sh[0] = (byte) i;
                WriteResult r = ctx.writeEvent(("e" + i).getBytes(), sh, List.of());
                writtenHashes.add(((WriteResult.Written) r).event().hash());
            }
        }
        try (RocksDbProducerContext audit = new RocksDbProducerContext("p", 0, tmp, kp)) {
            int i = 0;
            Iterator<CarveEvent> it = audit.events();
            while (it.hasNext()) {
                CarveEvent e = it.next();
                assertEquals(writtenHashes.get(i), e.hash(),
                        "event " + i + " hash MUST match the originally-signed hash");
                i++;
            }
        }
    }

    @Test
    void hlc_preserved_across_replay(@TempDir Path tmp) throws IOException {
        List<Long> writtenHlcs = new ArrayList<>();
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("p", 0, tmp, kp)) {
            for (int i = 0; i < 5; i++) {
                WriteResult r = ctx.writeEvent(("e" + i).getBytes(), new byte[32], List.of());
                writtenHlcs.add(((WriteResult.Written) r).event().hlc());
            }
        }
        try (RocksDbProducerContext audit = new RocksDbProducerContext("p", 0, tmp, kp)) {
            int i = 0;
            Iterator<CarveEvent> it = audit.events();
            while (it.hasNext()) {
                CarveEvent e = it.next();
                assertEquals(writtenHlcs.get(i).longValue(), e.hlc(),
                        "event " + i + " hlc MUST match (was synthetic 1,2,3,... under v0.1)");
                i++;
            }
        }
    }

    @Test
    void intendedAfter_preserved_across_replay(@TempDir Path tmp) throws IOException {
        EventHash predecessorA = newRandomHash((byte) 0x42);
        EventHash predecessorB = newRandomHash((byte) 0x43);
        List<EventHash> myIntended = List.of(predecessorA, predecessorB);

        try (RocksDbProducerContext ctx = new RocksDbProducerContext("p", 0, tmp, kp)) {
            ctx.writeEvent("e0".getBytes(), new byte[32], myIntended);
        }
        try (RocksDbProducerContext audit = new RocksDbProducerContext("p", 0, tmp, kp)) {
            CarveEvent e = audit.events().next();
            assertEquals(myIntended, e.intendedAfter(),
                    "intendedAfter MUST round-trip (was empty list under v0.1)");
        }
    }

    @Test
    void backcompat_legacy_store_without_envelope_log_still_readable(@TempDir Path tmp)
            throws IOException {
        // Simulate a v0.1 store : write events, then DELETE the envelope/ subdir as if it had
        // never been created. Re-opening should : (a) recreate an empty envelope DB, (b) the
        // events() iterator should fall back to the synthetic-envelope path with a warning,
        // (c) returned events have payload preserved but synthetic envelope.
        try (RocksDbProducerContext ctx = new RocksDbProducerContext("p", 0, tmp, kp)) {
            ctx.writeEvent("legacy-e0".getBytes(), new byte[32], List.of());
            ctx.writeEvent("legacy-e1".getBytes(), new byte[32], List.of());
        }
        // Erase the envelope log to simulate v0.1 layout
        Path envDir = tmp.resolve("envelopes");
        if (Files.exists(envDir)) {
            try (Stream<Path> walk = Files.walk(envDir)) {
                walk.sorted((a, b) -> b.getNameCount() - a.getNameCount())
                        .forEach(p -> { try { Files.deleteIfExists(p); } catch (IOException ignored) {} });
            }
        }
        try (RocksDbProducerContext audit = new RocksDbProducerContext("p", 0, tmp, kp)) {
            List<String> payloads = new ArrayList<>();
            audit.events().forEachRemaining(e -> payloads.add(new String(e.payload())));
            assertEquals(List.of("legacy-e0", "legacy-e1"), payloads,
                    "back-compat path MUST still surface payloads from v0.1 stores even without"
                            + " the envelope log");
        }
    }

    private static EventHash newRandomHash(byte seed) {
        byte[] h = new byte[32];
        for (int i = 0; i < 32; i++) h[i] = (byte) (seed + i);
        return new EventHash(h);
    }
}
