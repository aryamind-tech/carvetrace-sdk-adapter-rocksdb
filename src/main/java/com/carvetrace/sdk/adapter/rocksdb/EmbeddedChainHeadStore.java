/*
 * Copyright (c) 2026 Aryamind SARL. All rights reserved.
 *
 * This file is part of Carvetrace commercial software.
 * Use is governed by the proprietary license at the repository root
 * (see LICENSE file). Commercial license terms apply.
 *
 * Unauthorized copying, distribution, modification, or use of this
 * file, via any medium, is strictly prohibited.
 */
package com.carvetrace.sdk.pro.persistence.internal;

import com.carvetrace.protocol.event.EventHash;
import com.carvetrace.sdk.persistence.ChainHead;
import com.carvetrace.sdk.persistence.ChainHeadStore;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.DBOptions;
import org.rocksdb.OptimisticTransactionDB;
import org.rocksdb.ReadOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.Status;
import org.rocksdb.Transaction;
import org.rocksdb.WriteOptions;

/**
 * SDK-only {@link ChainHeadStore} implementation backed by a standalone embedded RocksDB instance
 * (D47.3, prompt 09.11). Mirrors {@code EmbeddedDeduplicationIndex} (09.08) — single-CF
 * {@link OptimisticTransactionDB} with row-level locking via {@code getForUpdate}.
 *
 * <p>Each on-disk value is a fixed 48-byte payload encoding the full {@link ChainHead} triple:
 *
 * <pre>
 *   [0  .. 32)  EventHash bytes
 *   [32 .. 40)  uint64 BE — producer-seq
 *   [40 .. 48)  int64 BE  — HLC
 * </pre>
 *
 * <p>Used in deployments where the producer is not connected to Carvetrace Store. Atomicity comes from
 * RocksDB's optimistic-transaction primitive — the same machinery the Store-backed implementation
 * uses, so the two implementations behave identically at the interface level.
 */
public final class EmbeddedChainHeadStore implements ChainHeadStore, AutoCloseable {

    static {
        RocksDB.loadLibrary();
    }

    private static final int VALUE_LENGTH = EventHash.LENGTH + 8 + 8;

    private final OptimisticTransactionDB db;
    private final DBOptions dbOptions;
    private final ColumnFamilyOptions cfOptions;
    private final ColumnFamilyHandle defaultCf;
    private final WriteOptions writeOptions;
    private final ReadOptions readOptions;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    public EmbeddedChainHeadStore(Path dbPath) {
        Objects.requireNonNull(dbPath, "dbPath");
        try {
            Files.createDirectories(dbPath);
        } catch (IOException e) {
            throw new UncheckedIOException(
                    "Cannot create embedded chain-head store directory " + dbPath, e);
        }
        this.dbOptions =
                new DBOptions().setCreateIfMissing(true).setCreateMissingColumnFamilies(true);
        this.cfOptions = new ColumnFamilyOptions();
        List<ColumnFamilyDescriptor> descriptors =
                List.of(new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, cfOptions));
        List<ColumnFamilyHandle> handles = new ArrayList<>(descriptors.size());
        OptimisticTransactionDB opened;
        try {
            opened =
                    OptimisticTransactionDB.open(
                            dbOptions, dbPath.toString(), descriptors, handles);
        } catch (RocksDBException e) {
            this.dbOptions.close();
            this.cfOptions.close();
            throw new IllegalStateException(
                    "Cannot open embedded chain-head store at " + dbPath, e);
        }
        this.db = opened;
        this.defaultCf = handles.get(0);
        this.writeOptions = new WriteOptions();
        this.readOptions = new ReadOptions();
    }

    @Override
    public Optional<ChainHead> getHead(String producerId, int shardId) {
        ensureOpen();
        try {
            byte[] value = db.get(defaultCf, key(producerId, shardId));
            return value == null ? Optional.empty() : Optional.of(decode(value));
        } catch (RocksDBException e) {
            throw new IllegalStateException("getHead failed", e);
        }
    }

    @Override
    public boolean compareAndSwap(
            String producerId, int shardId, ChainHead expected, ChainHead next) {
        ensureOpen();
        Objects.requireNonNull(expected, "expected");
        Objects.requireNonNull(next, "next");
        byte[] keyBytes = key(producerId, shardId);
        try (Transaction tx = db.beginTransaction(writeOptions)) {
            byte[] current = tx.getForUpdate(readOptions, defaultCf, keyBytes, /* exclusive */ true);
            ChainHead currentHead = current == null ? ChainHead.GENESIS : decode(current);
            if (!currentHead.hash().equals(expected.hash())) {
                tx.rollback();
                return false;
            }
            tx.put(defaultCf, keyBytes, encode(next));
            try {
                tx.commit();
                return true;
            } catch (RocksDBException e) {
                if (isConflict(e)) {
                    return false;
                }
                throw e;
            }
        } catch (RocksDBException e) {
            throw new IllegalStateException("compareAndSwap failed for key " + keyString(producerId, shardId), e);
        }
    }

    private void ensureOpen() {
        if (closed.get()) {
            throw new IllegalStateException("EmbeddedChainHeadStore is closed");
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        closeQuietly(defaultCf);
        closeQuietly(db);
        closeQuietly(readOptions);
        closeQuietly(writeOptions);
        closeQuietly(cfOptions);
        closeQuietly(dbOptions);
    }

    private static byte[] key(String producerId, int shardId) {
        return keyString(producerId, shardId).getBytes(StandardCharsets.UTF_8);
    }

    private static String keyString(String producerId, int shardId) {
        Objects.requireNonNull(producerId, "producerId");
        if (shardId < 0) {
            throw new IllegalArgumentException("shardId must be non-negative: " + shardId);
        }
        return producerId + "/" + shardId;
    }

    private static byte[] encode(ChainHead head) {
        ByteBuffer buf = ByteBuffer.allocate(VALUE_LENGTH);
        buf.put(head.hash().toByteArray());
        buf.putLong(head.producerSeq());
        buf.putLong(head.hlc());
        return buf.array();
    }

    private static ChainHead decode(byte[] bytes) {
        if (bytes.length != VALUE_LENGTH) {
            throw new IllegalStateException(
                    "Corrupt chain-head value: expected " + VALUE_LENGTH + " bytes, got " + bytes.length);
        }
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        byte[] hashBytes = new byte[EventHash.LENGTH];
        buf.get(hashBytes);
        long seq = buf.getLong();
        long hlc = buf.getLong();
        return new ChainHead(new EventHash(hashBytes), seq, hlc);
    }

    private static boolean isConflict(RocksDBException e) {
        Status status = e.getStatus();
        if (status == null) {
            return false;
        }
        Status.Code code = status.getCode();
        return code == Status.Code.Busy || code == Status.Code.TryAgain;
    }

    private static void closeQuietly(AutoCloseable c) {
        if (c == null) {
            return;
        }
        try {
            c.close();
        } catch (Exception ignored) {
            // best-effort cleanup
        }
    }
}
