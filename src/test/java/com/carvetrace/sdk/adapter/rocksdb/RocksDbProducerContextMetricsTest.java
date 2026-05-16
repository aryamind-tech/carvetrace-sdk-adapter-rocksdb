/*
 * Copyright (c) 2026 Aryamind SARL
 *
 * Licensed under the Apache License, Version 2.0.
 */
package com.carvetrace.sdk.adapter.rocksdb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.carvetrace.protocol.event.EventHash;
import com.carvetrace.protocol.producer.WriteResult;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.SecureRandom;
import java.security.spec.ECGenParameterSpec;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** v0.2.1 — assertions that the producer's Micrometer metrics fire on the documented paths. */
class RocksDbProducerContextMetricsTest {

    private static KeyPair newKeyPair() throws Exception {
        KeyPairGenerator kpg = KeyPairGenerator.getInstance("EC");
        kpg.initialize(new ECGenParameterSpec("secp256r1"), new SecureRandom());
        return kpg.generateKeyPair();
    }

    private static byte[] schemaHash(int seed) {
        byte[] h = new byte[32];
        for (int i = 0; i < 32; i++) h[i] = (byte) (seed + i);
        return h;
    }

    @Test
    void events_written_counter_increments_per_write(@TempDir Path tmp) throws Exception {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        try (RocksDbProducerContext ctx = new RocksDbProducerContext(
                "p1", 0, tmp, newKeyPair(), registry)) {
            ctx.writeEvent(new byte[] {1}, schemaHash(0), List.<EventHash>of());
            ctx.writeEvent(new byte[] {2}, schemaHash(0), List.<EventHash>of());
            ctx.writeEvent(new byte[] {3}, schemaHash(0), List.<EventHash>of());

            Counter c = registry.find("carvetrace_events_written_total")
                    .tag("producer_id", "p1")
                    .tag("shard_id", "0")
                    .counter();
            assertNotNull(c, "events_written counter must be registered");
            assertEquals(3.0, c.count(), 1e-9);
        }
    }

    @Test
    void writeEvent_timer_records_latency(@TempDir Path tmp) throws Exception {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        try (RocksDbProducerContext ctx = new RocksDbProducerContext(
                "p2", 0, tmp, newKeyPair(), registry)) {
            WriteResult result = ctx.writeEvent(new byte[] {1}, schemaHash(0), List.<EventHash>of());
            assertTrue(result instanceof WriteResult.Written);

            Timer t = registry.find("carvetrace_writeEvent_duration_seconds")
                    .tag("producer_id", "p2")
                    .timer();
            assertNotNull(t, "writeEvent timer must be registered");
            assertEquals(1, t.count(), "timer must have recorded exactly one sample");
        }
    }

    @Test
    void chain_seq_gauge_reflects_current_seq(@TempDir Path tmp) throws Exception {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        try (RocksDbProducerContext ctx = new RocksDbProducerContext(
                "p3", 0, tmp, newKeyPair(), registry)) {
            Gauge g = registry.find("carvetrace_chain_seq_current")
                    .tag("producer_id", "p3")
                    .gauge();
            assertNotNull(g, "chain_seq_current gauge must be registered");
            // Genesis state: -1.
            assertEquals(-1.0, g.value(), 1e-9);

            ctx.writeEvent(new byte[] {1}, schemaHash(0), List.<EventHash>of());
            ctx.writeEvent(new byte[] {2}, schemaHash(0), List.<EventHash>of());

            // After two writes: seq=1 (0-indexed).
            assertEquals(1.0, g.value(), 1e-9);
        }
    }

    @Test
    void chain_size_gauge_registered(@TempDir Path tmp) throws Exception {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        try (RocksDbProducerContext ctx = new RocksDbProducerContext(
                "p4", 0, tmp, newKeyPair(), registry)) {
            Gauge g = registry.find("carvetrace_chain_size_bytes")
                    .tag("producer_id", "p4")
                    .gauge();
            assertNotNull(g, "chain_size_bytes gauge must be registered");
            // value() may be 0 if no SST files have flushed yet; just assert registration succeeded
            // and the gauge is queryable. Real workloads see this populate after writes + flush.
            assertTrue(g.value() >= 0.0);
        }
    }
}
