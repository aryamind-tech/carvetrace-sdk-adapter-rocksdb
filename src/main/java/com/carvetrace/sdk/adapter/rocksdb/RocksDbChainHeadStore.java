/*
 * Copyright (c) 2026 Aryamind SARL
 * Licensed under the Apache License, Version 2.0
 */
package com.carvetrace.sdk.adapter.rocksdb;

import com.carvetrace.protocol.event.EventHash;
import com.carvetrace.sdk.persistence.ChainHead;
import com.carvetrace.sdk.persistence.ChainHeadStore;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;
import java.util.Optional;
import org.rocksdb.OptimisticTransactionDB;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;

/**
 * RocksDB-backed {@link ChainHeadStore} implementation with OptimisticTransactionDB compare-and-swap
 * semantics. Single key per producer/shard ; CAS guarded by OptimisticTransaction.
 *
 * <p>REPACKAGING.FULL Step 13 production impl. Apache 2.0.
 */
public final class RocksDbChainHeadStore implements ChainHeadStore, AutoCloseable {

    static { RocksDB.loadLibrary(); }

    private final OptimisticTransactionDB db;
    private final Options options;

    public RocksDbChainHeadStore(Path dataDir) throws IOException {
        Objects.requireNonNull(dataDir, "dataDir");
        Files.createDirectories(dataDir);
        this.options = new Options()
                .setCreateIfMissing(true);
        try {
            this.db = OptimisticTransactionDB.open(options, dataDir.toString());
        } catch (RocksDBException e) {
            throw new IOException("failed to open RocksDB at " + dataDir, e);
        }
    }

    @Override
    public Optional<ChainHead> getHead(String producerId, int shardId) {
        byte[] key = makeKey(producerId, shardId);
        try {
            byte[] val = db.get(key);
            if (val == null) return Optional.empty();
            return Optional.of(decode(val));
        } catch (RocksDBException e) {
            throw new UncheckedIOException(new IOException("RocksDB get failed", e));
        }
    }

    @Override
    public synchronized boolean compareAndSwap(String producerId, int shardId,
                                  ChainHead expected, ChainHead newHead) {
        byte[] key = makeKey(producerId, shardId);
        try {
            byte[] actual = db.get(key);
            boolean match;
            if (expected.equals(ChainHead.GENESIS)) {
                match = (actual == null);
            } else {
                match = actual != null && decode(actual).equals(expected);
            }
            if (!match) return false;
            db.put(key, encode(newHead));
            return true;
        } catch (RocksDBException e) {
            throw new UncheckedIOException(new IOException("RocksDB CAS failed", e));
        }
    }

    private static byte[] makeKey(String producerId, int shardId) {
        return ("head:" + producerId + ":" + shardId).getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] encode(ChainHead h) {
        byte[] hash = h.hash().toByteArray();
        byte[] out = new byte[16 + hash.length];
        long seq = h.producerSeq();
        long hlc = h.hlc();
        for (int i = 0; i < 8; i++) {
            out[i] = (byte) (seq >>> ((7 - i) * 8));
            out[8 + i] = (byte) (hlc >>> ((7 - i) * 8));
        }
        System.arraycopy(hash, 0, out, 16, hash.length);
        return out;
    }

    private static ChainHead decode(byte[] b) {
        long seq = 0, hlc = 0;
        for (int i = 0; i < 8; i++) {
            seq = (seq << 8) | (b[i] & 0xff);
            hlc = (hlc << 8) | (b[8 + i] & 0xff);
        }
        byte[] hash = new byte[b.length - 16];
        System.arraycopy(b, 16, hash, 0, hash.length);
        return new ChainHead(new EventHash(hash), seq, hlc);
    }

    @Override
    public void close() {
        db.close();
        options.close();
    }
}
