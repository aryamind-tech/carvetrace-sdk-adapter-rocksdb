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
import com.carvetrace.sdk.persistence.ConsumerCheckpointer;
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
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.WriteOptions;

/**
 * SDK-only {@link ConsumerCheckpointer} implementation backed by a standalone embedded RocksDB
 * instance (D47.3, prompt 09.11). Mirrors {@link EmbeddedChainHeadStore} structure: single-CF
 * {@link OptimisticTransactionDB}, fixed 48-byte values, last-write-wins semantics on
 * {@link #recordCheckpoint}.
 */
public final class EmbeddedConsumerCheckpointer implements ConsumerCheckpointer, AutoCloseable {

    static {
        RocksDB.loadLibrary();
    }

    private static final int VALUE_LENGTH = EventHash.LENGTH + 8 + 8;

    private final OptimisticTransactionDB db;
    private final DBOptions dbOptions;
    private final ColumnFamilyOptions cfOptions;
    private final ColumnFamilyHandle defaultCf;
    private final WriteOptions writeOptions;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    public EmbeddedConsumerCheckpointer(Path dbPath) {
        Objects.requireNonNull(dbPath, "dbPath");
        try {
            Files.createDirectories(dbPath);
        } catch (IOException e) {
            throw new UncheckedIOException(
                    "Cannot create embedded consumer-checkpoint directory " + dbPath, e);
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
                    "Cannot open embedded consumer-checkpointer at " + dbPath, e);
        }
        this.db = opened;
        this.defaultCf = handles.get(0);
        this.writeOptions = new WriteOptions();
    }

    @Override
    public Optional<ChainHead> getCheckpoint(String consumerId, String producerId) {
        ensureOpen();
        try {
            byte[] value = db.get(defaultCf, key(consumerId, producerId));
            return value == null ? Optional.empty() : Optional.of(decode(value));
        } catch (RocksDBException e) {
            throw new IllegalStateException("getCheckpoint failed", e);
        }
    }

    @Override
    public void recordCheckpoint(String consumerId, String producerId, ChainHead position) {
        ensureOpen();
        Objects.requireNonNull(position, "position");
        try {
            db.put(defaultCf, writeOptions, key(consumerId, producerId), encode(position));
        } catch (RocksDBException e) {
            throw new IllegalStateException("recordCheckpoint failed", e);
        }
    }

    private void ensureOpen() {
        if (closed.get()) {
            throw new IllegalStateException("EmbeddedConsumerCheckpointer is closed");
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        closeQuietly(defaultCf);
        closeQuietly(db);
        closeQuietly(writeOptions);
        closeQuietly(cfOptions);
        closeQuietly(dbOptions);
    }

    private static byte[] key(String consumerId, String producerId) {
        Objects.requireNonNull(consumerId, "consumerId");
        Objects.requireNonNull(producerId, "producerId");
        return (consumerId + "/" + producerId).getBytes(StandardCharsets.UTF_8);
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
                    "Corrupt checkpoint value: expected " + VALUE_LENGTH + " bytes, got " + bytes.length);
        }
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        byte[] hashBytes = new byte[EventHash.LENGTH];
        buf.get(hashBytes);
        long seq = buf.getLong();
        long hlc = buf.getLong();
        return new ChainHead(new EventHash(hashBytes), seq, hlc);
    }

    private static void closeQuietly(AutoCloseable c) {
        if (c == null) {
            return;
        }
        try {
            c.close();
        } catch (Exception ignored) {
            // best-effort
        }
    }
}
