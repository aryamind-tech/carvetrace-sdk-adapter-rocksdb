/*
 * Copyright (c) 2026 Aryamind SARL
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.carvetrace.sdk.adapter.rocksdb;

import com.carvetrace.protocol.event.EventHash;
import com.carvetrace.sdk.ingestion.InboundBuffer;
import com.carvetrace.sdk.ingestion.InboundBufferFullException;
import com.carvetrace.sdk.ingestion.InboundBufferFullPolicy;
import com.carvetrace.sdk.ingestion.ProducerInboundRecord;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;
import org.rocksdb.WriteBatch;
import org.rocksdb.WriteOptions;

/**
 * RocksDB-backed {@link InboundBuffer} : durable FIFO + bounded enqueue + commit cursor. The
 * service-mode default ingestion source for clients without an external broker.
 *
 * <p>On-disk layout (single RocksDB instance at {@code dataDir}) :
 *
 * <ul>
 *   <li>{@code rec:<16-byte-BE-offset>} → encoded {@link ProducerInboundRecord} bytes
 *   <li>{@code _meta:next_offset} → 8-byte BE long (next offset to assign)
 *   <li>{@code _meta:committed_offset} → 8-byte BE long (highest committed offset ; -1 = none)
 * </ul>
 *
 * <p>Atomicity : enqueue uses a single {@link WriteBatch} for (record put, next-offset update)
 * with {@code WriteOptions.setSync(true)} for WAL fsync before return. commitDurable uses a
 * single WriteBatch for (record deletes, committed-offset update) with sync=true. Restart
 * survival is therefore enforced for both directions.
 *
 * <p>Preimage statement : the buffer transports filled proto bytes between the ingestion
 * endpoint and the chain drain. The stored bytes are byte-identical to what the client supplied
 * and what {@code writeEvent} signs downstream. No hashing or signing happens in this class.
 */
public final class RocksDbInboundBuffer implements InboundBuffer {

    static {
        RocksDB.loadLibrary();
    }

    private static final byte[] REC_PREFIX = "rec:".getBytes(StandardCharsets.UTF_8);
    private static final byte[] NEXT_OFFSET_KEY = "_meta:next_offset".getBytes(StandardCharsets.UTF_8);
    private static final byte[] COMMITTED_OFFSET_KEY =
            "_meta:committed_offset".getBytes(StandardCharsets.UTF_8);
    private static final String SOURCE_POSITION_PREFIX = "buf:";

    private final RocksDB db;
    private final Options options;
    private final long capacity;
    private final InboundBufferFullPolicy fullPolicy;
    private final AtomicLong nextOffset = new AtomicLong();
    private final AtomicLong committedOffset = new AtomicLong(-1L);
    private final Object lock = new Object();
    private volatile boolean closed;

    public RocksDbInboundBuffer(Path dataDir, long capacity, InboundBufferFullPolicy fullPolicy)
            throws IOException {
        Objects.requireNonNull(dataDir, "dataDir");
        Objects.requireNonNull(fullPolicy, "fullPolicy");
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be > 0 (got " + capacity + ")");
        }
        this.capacity = capacity;
        this.fullPolicy = fullPolicy;
        Files.createDirectories(dataDir);
        this.options = new Options().setCreateIfMissing(true);
        try {
            this.db = RocksDB.open(options, dataDir.toString());
        } catch (RocksDBException e) {
            options.close();
            throw new IOException("failed to open buffer dir " + dataDir, e);
        }
        // Restore cursor state from meta keys.
        try {
            byte[] nv = db.get(NEXT_OFFSET_KEY);
            if (nv != null) {
                nextOffset.set(readLong(nv));
            }
            byte[] cv = db.get(COMMITTED_OFFSET_KEY);
            if (cv != null) {
                committedOffset.set(readLong(cv));
            }
        } catch (RocksDBException e) {
            try {
                db.close();
            } catch (Exception ignored) {
                /* close failure on rollback path — preserve original exception */
            }
            options.close();
            throw new IOException("failed to read buffer meta state", e);
        }
    }

    @Override
    public void enqueue(ProducerInboundRecord record) throws InterruptedException {
        Objects.requireNonNull(record, "record");
        synchronized (lock) {
            // Wait for capacity, or reject, per policy.
            while (currentPending() >= capacity) {
                if (closed) {
                    throw new InterruptedException("buffer closed while waiting for capacity");
                }
                if (fullPolicy == InboundBufferFullPolicy.REJECT) {
                    throw new InboundBufferFullException(capacity, currentPending());
                }
                // BLOCK : wait for commit or close to free space.
                lock.wait();
            }
            // Re-check closed after wait — a wait() may have returned because close() ran.
            if (closed) {
                throw new InterruptedException("buffer closed");
            }
            long offset = nextOffset.get();
            // Stamp the buffer's source position so the drain loop's commitDurable can map
            // it back to an offset. The original sourcePosition (if any) the caller supplied
            // is overridden — the buffer owns this string for records it persists.
            String bufPos = SOURCE_POSITION_PREFIX + String.format("%016x", offset);
            ProducerInboundRecord stored =
                    new ProducerInboundRecord(
                            record.payload(),
                            record.eventType(),
                            record.schemaHash(),
                            record.intendedAfter(),
                            record.idempotencyToken(),
                            bufPos);
            byte[] encoded = encode(stored);
            try (WriteBatch batch = new WriteBatch();
                    WriteOptions opts = new WriteOptions().setSync(true)) {
                batch.put(recKey(offset), encoded);
                batch.put(NEXT_OFFSET_KEY, longBytes(offset + 1));
                db.write(opts, batch);
            } catch (RocksDBException e) {
                throw new UncheckedIOException(new IOException("buffer enqueue failed", e));
            }
            nextOffset.set(offset + 1);
            lock.notifyAll();
        }
    }

    @Override
    public void drain(Consumer<ProducerInboundRecord> callback) {
        Objects.requireNonNull(callback, "callback");
        long cursor = committedOffset.get() + 1;
        while (true) {
            ProducerInboundRecord rec = null;
            long offset = -1;
            // Read the next record UNDER the lock so close() cannot race the db.
            // The callback then runs OUTSIDE the lock — callback may call commitDurable,
            // which acquires the lock ; running callback inside the lock would deadlock.
            synchronized (lock) {
                if (closed) return;
                if (nextOffset.get() <= cursor) {
                    // No record at cursor ; wait for enqueue or close.
                    try {
                        lock.wait(100);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    continue;
                }
                try (RocksIterator it = db.newIterator()) {
                    it.seek(recKey(cursor));
                    if (it.isValid() && isRecKey(it.key())) {
                        offset = parseRecKey(it.key());
                        rec = decode(it.value());
                    }
                }
            }
            if (rec == null) {
                // The cursor's record was deleted (e.g. by a commit). Advance past it.
                cursor++;
                continue;
            }
            // Deliver outside the lock so callback->commitDurable doesn't deadlock.
            callback.accept(rec);
            cursor = offset + 1;
        }
    }

    @Override
    public void commitDurable(String sourcePosition) {
        Objects.requireNonNull(sourcePosition, "sourcePosition");
        long offset = parseSourcePositionOffset(sourcePosition);
        synchronized (lock) {
            if (closed) return; // closed buffer = no-op (the chain still has the event)
            long current = committedOffset.get();
            if (offset <= current) {
                return; // idempotent : already committed
            }
            try (WriteBatch batch = new WriteBatch();
                    WriteOptions opts = new WriteOptions().setSync(true)) {
                for (long o = current + 1; o <= offset; o++) {
                    batch.delete(recKey(o));
                }
                batch.put(COMMITTED_OFFSET_KEY, longBytes(offset));
                db.write(opts, batch);
            } catch (RocksDBException e) {
                throw new UncheckedIOException(new IOException("buffer commit failed", e));
            }
            committedOffset.set(offset);
            lock.notifyAll();
        }
    }

    @Override
    public long pending() {
        synchronized (lock) {
            return currentPending();
        }
    }

    @Override
    public long capacity() {
        return capacity;
    }

    @Override
    public InboundBufferFullPolicy fullPolicy() {
        return fullPolicy;
    }

    @Override
    public void close() {
        synchronized (lock) {
            if (closed) return;
            closed = true;
            lock.notifyAll();
            // Close db UNDER the lock — any in-flight drain iteration is already either
            // (a) waiting on lock.wait() and woke up to see closed=true, OR
            // (b) finishing its synchronized block before this close() acquired the lock.
            // In either case no thread can be inside a db operation when we close the db.
            try {
                db.close();
            } catch (Exception ignored) {
                /* best-effort close */
            }
            try {
                options.close();
            } catch (Exception ignored) {
                /* best-effort close */
            }
        }
    }

    /** Caller must hold {@code lock}. */
    private long currentPending() {
        return nextOffset.get() - committedOffset.get() - 1;
    }

    private static byte[] recKey(long offset) {
        byte[] key = new byte[REC_PREFIX.length + 16];
        System.arraycopy(REC_PREFIX, 0, key, 0, REC_PREFIX.length);
        // 16-byte big-endian (matches RocksDbProducerContext.makeEventKey).
        for (int i = 15; i >= 0; i--) {
            key[REC_PREFIX.length + i] = (byte) (offset & 0xff);
            offset >>>= 8;
        }
        return key;
    }

    private static boolean isRecKey(byte[] key) {
        if (key.length != REC_PREFIX.length + 16) return false;
        for (int i = 0; i < REC_PREFIX.length; i++) {
            if (key[i] != REC_PREFIX[i]) return false;
        }
        return true;
    }

    private static long parseRecKey(byte[] key) {
        long offset = 0;
        for (int i = 0; i < 16; i++) {
            offset = (offset << 8) | (key[REC_PREFIX.length + i] & 0xff);
        }
        return offset;
    }

    private static long parseSourcePositionOffset(String sourcePosition) {
        if (!sourcePosition.startsWith(SOURCE_POSITION_PREFIX)) {
            throw new IllegalArgumentException(
                    "sourcePosition does not match buffer convention '"
                            + SOURCE_POSITION_PREFIX
                            + "<hex>' : "
                            + sourcePosition);
        }
        try {
            return Long.parseUnsignedLong(
                    sourcePosition.substring(SOURCE_POSITION_PREFIX.length()), 16);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    "sourcePosition has non-hex offset : " + sourcePosition, e);
        }
    }

    private static byte[] longBytes(long v) {
        return ByteBuffer.allocate(8).putLong(v).array();
    }

    private static long readLong(byte[] b) {
        if (b.length != 8) {
            throw new IllegalArgumentException("expected 8-byte long, got " + b.length);
        }
        return ByteBuffer.wrap(b).getLong();
    }

    /** Custom binary encoding for {@link ProducerInboundRecord}. Length-prefixed fields. */
    static byte[] encode(ProducerInboundRecord r) {
        try {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            DataOutputStream d = new DataOutputStream(out);
            byte[] payload = r.payload();
            d.writeInt(payload.length);
            d.write(payload);
            byte[] et = r.eventType().getBytes(StandardCharsets.UTF_8);
            d.writeInt(et.length);
            d.write(et);
            d.write(r.schemaHash()); // exactly 32 bytes ; record constructor enforces width
            d.writeInt(r.intendedAfter().size());
            for (EventHash h : r.intendedAfter()) {
                d.write(h.toByteArray()); // 32 bytes
            }
            byte[] tok = r.idempotencyToken();
            d.writeInt(tok.length);
            d.write(tok);
            byte[] sp = r.sourcePosition().getBytes(StandardCharsets.UTF_8);
            d.writeInt(sp.length);
            d.write(sp);
            return out.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    static ProducerInboundRecord decode(byte[] bytes) {
        try (DataInputStream in = new DataInputStream(new java.io.ByteArrayInputStream(bytes))) {
            byte[] payload = readBytes(in, in.readInt());
            String eventType = new String(readBytes(in, in.readInt()), StandardCharsets.UTF_8);
            byte[] schema = readBytes(in, 32);
            int n = in.readInt();
            List<EventHash> intended = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                intended.add(new EventHash(readBytes(in, 32)));
            }
            byte[] tok = readBytes(in, in.readInt());
            String sp = new String(readBytes(in, in.readInt()), StandardCharsets.UTF_8);
            return new ProducerInboundRecord(payload, eventType, schema, intended, tok, sp);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static byte[] readBytes(DataInputStream in, int n) throws IOException {
        byte[] b = new byte[n];
        in.readFully(b);
        return b;
    }
}
