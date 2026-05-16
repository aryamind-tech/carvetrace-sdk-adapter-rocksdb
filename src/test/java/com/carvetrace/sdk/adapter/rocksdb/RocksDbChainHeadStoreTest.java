/*
 * Copyright (c) 2026 Aryamind SARL
 * Licensed under the Apache License, Version 2.0
 */
package com.carvetrace.sdk.adapter.rocksdb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.carvetrace.protocol.event.EventHash;
import com.carvetrace.sdk.persistence.ChainHead;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RocksDbChainHeadStoreTest {

    @Test void initial_state_is_empty(@TempDir Path tmp) throws IOException {
        try (RocksDbChainHeadStore store = new RocksDbChainHeadStore(tmp)) {
            assertEquals(Optional.empty(), store.getHead("payments", 0));
        }
    }

    @Test void cas_from_empty_succeeds(@TempDir Path tmp) throws IOException {
        try (RocksDbChainHeadStore store = new RocksDbChainHeadStore(tmp)) {
            ChainHead next = new ChainHead(
                    new EventHash(new byte[32]), 0, 12345L);
            assertTrue(store.compareAndSwap("payments", 0, ChainHead.GENESIS, next));
            assertEquals(Optional.of(next), store.getHead("payments", 0));
        }
    }

    @Test void cas_with_stale_expected_fails(@TempDir Path tmp) throws IOException {
        try (RocksDbChainHeadStore store = new RocksDbChainHeadStore(tmp)) {
            byte[] h1 = new byte[32]; h1[0] = 1;
            byte[] h2 = new byte[32]; h2[0] = 2;
            ChainHead first = new ChainHead(new EventHash(h1), 0, 1L);
            ChainHead second = new ChainHead(new EventHash(h2), 1, 2L);
            assertTrue(store.compareAndSwap("payments", 0, ChainHead.GENESIS, first));
            // Stale CAS using GENESIS — should fail
            assertFalse(store.compareAndSwap("payments", 0, ChainHead.GENESIS, second));
            assertEquals(Optional.of(first), store.getHead("payments", 0));
        }
    }

    @Test void chain_extension_round_trip(@TempDir Path tmp) throws IOException {
        try (RocksDbChainHeadStore store = new RocksDbChainHeadStore(tmp)) {
            byte[] h1 = new byte[32]; h1[0] = 1;
            byte[] h2 = new byte[32]; h2[0] = 2;
            ChainHead first = new ChainHead(new EventHash(h1), 0, 1L);
            ChainHead second = new ChainHead(new EventHash(h2), 1, 2L);
            assertTrue(store.compareAndSwap("payments", 0, ChainHead.GENESIS, first));
            assertTrue(store.compareAndSwap("payments", 0, first, second));
            assertEquals(Optional.of(second), store.getHead("payments", 0));
        }
    }

    @Test void multiple_producers_isolated(@TempDir Path tmp) throws IOException {
        try (RocksDbChainHeadStore store = new RocksDbChainHeadStore(tmp)) {
            byte[] h1 = new byte[32]; h1[0] = 1;
            byte[] h2 = new byte[32]; h2[0] = 2;
            ChainHead a = new ChainHead(new EventHash(h1), 0, 100L);
            ChainHead b = new ChainHead(new EventHash(h2), 0, 200L);
            assertTrue(store.compareAndSwap("payments", 0, ChainHead.GENESIS, a));
            assertTrue(store.compareAndSwap("audits", 0, ChainHead.GENESIS, b));
            assertEquals(Optional.of(a), store.getHead("payments", 0));
            assertEquals(Optional.of(b), store.getHead("audits", 0));
        }
    }
}
