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

import com.carvetrace.protocol.chain.HashComputer;
import com.carvetrace.protocol.content.ContentRef;
import com.carvetrace.protocol.crypto.KeyFingerprint;
import com.carvetrace.protocol.event.CarveEvent;
import com.carvetrace.protocol.event.EventHash;
import com.carvetrace.protocol.producer.WriteResult;
import com.carvetrace.sdk.EventSigner;
import com.carvetrace.sdk.chain.ProducerContext;
import com.carvetrace.sdk.persistence.ChainHead;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Metrics;
import io.micrometer.core.instrument.Timer;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;
import org.rocksdb.WriteBatch;
import org.rocksdb.WriteOptions;

/**
 * Concrete RocksDB-backed {@link ProducerContext} implementation for CarveTrace v0. Wraps
 * {@link RocksDbChainHeadStore} for chain-head CAS + an event log column family for the actual
 * event payloads. Apache 2.0.
 *
 * <p>REPACKAGING.FULL Step 13 production. Single-writer per (producerId, shardId) per the SDK
 * contract — the {@code writeEvent} family is internally synchronised so concurrent calls from
 * the same instance serialise correctly.
 *
 * <p>v0 simplifications versus the full {@code carvetrace-store} ProducerContext (per Step 19
 * clustering ARCHIVED) :
 * <ul>
 *   <li>No segment management — events are written one-per-row in a flat RocksDB column family
 *       keyed by {@code (producerId, producerSeq)}.</li>
 *   <li>No HLC clock service — HLC is monotonically increased from {@link System#currentTimeMillis()}
 *       per write, with the writer-side guard that HLC is strictly greater than the previous head's
 *       HLC (the §3.3 §5 monotonicity contract).</li>
 *   <li>No replication coordinator — single-node only.</li>
 *   <li>Idempotency-token deduplication IS supported (v0.4 service-mode foundation). When a
 *       non-empty {@code idempotencyToken} is passed to {@code writeEvent}, the index is
 *       checked BEFORE the chain extension : a hit returns {@link WriteResult.Deduplicated}
 *       without appending. Atomicity of (event payload, idem-index entry) is guaranteed by a
 *       single RocksDB {@link WriteBatch} on the event log, written with
 *       {@code WriteOptions.setSync(true)} so the WAL is fsync'd before {@code writeEvent}
 *       returns — restart-survival is therefore enforced. Null or zero-length tokens skip the
 *       dedup gate entirely (two tokenless writes produce two distinct events).</li>
 * </ul>
 *
 * <p>The chain envelope ({@link CarveEvent}) and the canonical preimage ({@link HashComputer})
 * are identical to the full {@code carvetrace-store} path, so cross-impl harness 28/28 byte-identity
 * is preserved by construction.
 */
public final class RocksDbProducerContext implements ProducerContext {

    static { RocksDB.loadLibrary(); }

    private static final Logger LOG = Logger.getLogger(RocksDbProducerContext.class.getName());

    private final String producerId;
    private final int shardId;
    private final KeyPair keyPair;
    private final EventSigner signer;
    private final byte[] producerKeyFingerprint;
    private final RocksDbChainHeadStore headStore;
    private final RocksDB eventLog;
    private final Options eventLogOptions;
    /** v0.1.1 — full {@link CarveEvent} envelopes, keyed by 16-byte zero-padded seq.
     *  Lives at {@code dataDir/envelopes/} alongside {@code heads/} and {@code events/}. */
    private final RocksDB envelopeLog;
    private final Options envelopeLogOptions;
    private final AtomicLong hlcWatermark = new AtomicLong(0);

    // v0.2.1 — Micrometer instrumentation. Registered against Metrics.globalRegistry, which is a
    // no-op until an application wires a real registry (e.g., via Spring Boot's Prometheus
    // auto-config). Tagged with producer_id + shard_id so dashboards can break down per shard.
    private final Counter eventsWrittenCounter;
    private final Timer writeEventTimer;
    private final Counter writeEventErrorsCounter;

    /**
     * Caller-injected extractor for the payload-field side-index (Phase D.2). Default
     * {@link IndexableFieldExtractor#NO_OP} preserves byte-identical behaviour with pre-D.2
     * callers — the event preimage / hash / signature do not depend on this field. {@code
     * volatile} so callers can swap the extractor between writes without locking.
     *
     * <p>Used in {@code doWriteInternalUntimed} after the hash is computed and BEFORE the
     * WriteBatch closes — index puts ride in the same atomic batch as the payload + idem-index
     * (non-negotiable per Phase D audit).
     */
    private volatile IndexableFieldExtractor payloadFieldExtractor = IndexableFieldExtractor.NO_OP;

    public RocksDbProducerContext(String producerId, int shardId, Path dataDir, KeyPair keyPair)
            throws IOException {
        this(producerId, shardId, dataDir, keyPair, Metrics.globalRegistry);
    }

    /**
     * v0.2.1 overload that takes an explicit {@link MeterRegistry}. Use this when the application
     * has multiple isolated registries (composite registries, test fixtures, etc.). The
     * 4-arg constructor delegates here with {@link Metrics#globalRegistry}.
     */
    public RocksDbProducerContext(String producerId, int shardId, Path dataDir, KeyPair keyPair,
                                  MeterRegistry meterRegistry) throws IOException {
        this.producerId = Objects.requireNonNull(producerId, "producerId");
        this.shardId = shardId;
        this.keyPair = Objects.requireNonNull(keyPair, "keyPair");
        this.signer = new EventSigner(keyPair.getPrivate());
        this.producerKeyFingerprint = KeyFingerprint.fingerprint(keyPair.getPublic());
        Objects.requireNonNull(dataDir, "dataDir");
        Files.createDirectories(dataDir);
        this.headStore = new RocksDbChainHeadStore(dataDir.resolve("heads"));
        Path logDir = dataDir.resolve("events");
        Files.createDirectories(logDir);
        this.eventLogOptions = new Options().setCreateIfMissing(true);
        try {
            this.eventLog = RocksDB.open(eventLogOptions, logDir.toString());
        } catch (RocksDBException e) {
            headStore.close();
            eventLogOptions.close();
            throw new IOException("failed to open event log at " + logDir, e);
        }
        // v0.1.1 envelope log — full CarveEvent persisted per write. Empty for stores migrated
        // from v0.1 ; events() falls back to the synthetic-envelope path (with a warning) for
        // those stores.
        Path envDir = dataDir.resolve("envelopes");
        Files.createDirectories(envDir);
        this.envelopeLogOptions = new Options().setCreateIfMissing(true);
        try {
            this.envelopeLog = RocksDB.open(envelopeLogOptions, envDir.toString());
        } catch (RocksDBException e) {
            try { eventLog.close(); } catch (Exception ignored) {}
            eventLogOptions.close();
            envelopeLogOptions.close();
            headStore.close();
            throw new IOException("failed to open envelope log at " + envDir, e);
        }
        // Restore HLC watermark from existing head, if any
        headStore.getHead(producerId, shardId).ifPresent(h -> hlcWatermark.set(h.hlc()));

        // v0.2.1 — Micrometer registrations. globalRegistry is a no-op until wired.
        MeterRegistry registry = Objects.requireNonNull(meterRegistry, "meterRegistry");
        String shardTag = String.valueOf(shardId);
        this.eventsWrittenCounter = Counter.builder("carvetrace_events_written_total")
                .description("Total events written to the chain log")
                .tag("producer_id", producerId)
                .tag("shard_id", shardTag)
                .register(registry);
        this.writeEventTimer = Timer.builder("carvetrace_writeEvent_duration_seconds")
                .description("Latency of writeEvent (chain extension + RocksDB put)")
                .tag("producer_id", producerId)
                .tag("shard_id", shardTag)
                .publishPercentileHistogram()
                .register(registry);
        this.writeEventErrorsCounter = Counter.builder("carvetrace_writeEvent_errors_total")
                .description("Errors during writeEvent (IOException / RocksDB failure)")
                .tag("producer_id", producerId)
                .tag("shard_id", shardTag)
                .register(registry);
        // Chain-state gauges (polled by Micrometer at scrape time).
        Gauge.builder("carvetrace_chain_seq_current", this,
                        ctx -> (double) ctx.currentSeqOrMinusOne())
                .description("Current chain head seq (genesis = -1)")
                .tag("producer_id", producerId)
                .tag("shard_id", shardTag)
                .register(registry);
        Gauge.builder("carvetrace_chain_size_bytes", this,
                        ctx -> (double) ctx.estimateChainSizeBytes())
                .description("Estimated RocksDB chain size in bytes")
                .tag("producer_id", producerId)
                .tag("shard_id", shardTag)
                .register(registry);
    }

    /** v0.2.1 — gauge support for carvetrace_chain_seq_current. -1 for an empty chain. */
    long currentSeqOrMinusOne() {
        return headStore.getHead(producerId, shardId)
                .map(ChainHead::producerSeq)
                .orElse(-1L);
    }

    /** v0.2.1 — gauge support for carvetrace_chain_size_bytes. Estimates via RocksDB's
     *  approximate-size API; falls back to 0 if the property isn't available. */
    long estimateChainSizeBytes() {
        try {
            String value = eventLog.getProperty("rocksdb.total-sst-files-size");
            return value == null ? 0L : Long.parseLong(value);
        } catch (RocksDBException | NumberFormatException e) {
            return 0L;
        }
    }

    @Override public String producerId() { return producerId; }
    @Override public int shardId() { return shardId; }
    @Override public KeyPair keyPair() { return keyPair; }
    @Override public byte[] producerKeyFingerprint() { return producerKeyFingerprint.clone(); }

    /**
     * Phase D.2 — wire a payload-field extractor. The next {@code writeEvent} call will use it to
     * populate the {@code idx:} side-index inside the same WriteBatch as the payload. Passing
     * {@code null} resets to {@link IndexableFieldExtractor#NO_OP} (no index puts).
     *
     * <p>Safe to call between writes ; not safe to call concurrently with a write (the field is
     * volatile but writeEvent is synchronized — change the extractor outside that lock).
     */
    public void setPayloadFieldExtractor(IndexableFieldExtractor extractor) {
        this.payloadFieldExtractor = extractor == null ? IndexableFieldExtractor.NO_OP : extractor;
    }

    @Override
    public EventHash currentHead() {
        return headStore.getHead(producerId, shardId)
                .map(ChainHead::hash)
                .orElse(EventHash.GENESIS);
    }

    @Override
    public long currentSeq() {
        return currentSeqOrMinusOne();
    }

    @Override
    public synchronized WriteResult writeEvent(
            byte[] payload, byte[] schemaHash, List<EventHash> intendedAfter) throws IOException {
        return doWriteInternal(payload, schemaHash, intendedAfter, null);
    }

    @Override
    public synchronized WriteResult writeEvent(
            byte[] payload, String eventType, byte[] schemaHash, List<EventHash> intendedAfter)
            throws IOException {
        // Delegate to the 5-arg form with a null idempotencyToken — preserves byte-identical
        // behaviour with the v0.1 4-arg path for callers that don't supply a token.
        return writeEvent(payload, eventType, schemaHash, intendedAfter, null);
    }

    @Override
    public synchronized WriteResult writeEvent(
            byte[] payload, String eventType, byte[] schemaHash, List<EventHash> intendedAfter,
            byte[] idempotencyToken) throws IOException {
        // eventType is metadata only — captured in a side index for F-STORE-QUERY-1 retrieval,
        // does NOT modify the canonical preimage.
        // idempotencyToken is also out-of-preimage : NEVER passed into HashComputer.preimage(...).
        // Doing so would conflate the dedup key with the schema descriptor and silently change the
        // event's canonical hash (the v0.1 Issue 12.4 bug).
        //
        // DEDUP GATE (v0.4 service-mode) : if a non-empty token is supplied AND it is already
        // recorded in the idem-index, return WriteResult.Deduplicated WITHOUT appending. Null or
        // zero-length tokens skip the gate (two tokenless writes MUST yield two distinct events).
        if (idempotencyToken != null && idempotencyToken.length > 0) {
            EventHash existing = lookupIdemIndex(idempotencyToken);
            if (existing != null) {
                return new WriteResult.Deduplicated(existing);
            }
        }
        // Token absent (skip dedup) or token miss (new write). The atomic write of
        // (event payload, idem-index entry) is performed inside doWriteInternal via a
        // single RocksDB WriteBatch with sync=true.
        WriteResult result = doWriteInternal(payload, schemaHash, intendedAfter, idempotencyToken);
        if (!(result instanceof WriteResult.Written w)) {
            return result;
        }
        if (eventType != null && !eventType.isEmpty()) {
            try {
                // v0.1.2 — encode the binary hash as plain hex (Issue 12.5 fix). The v0.1
                // path stuffed raw 32-byte hash bytes through ISO_8859_1 → UTF-8 round-trip
                // which produced unstable key bytes for any byte > 0x7F. Hex encoding is
                // injective + UTF-8-safe + reproducible across runs. Reader supports both
                // formats (see lookupHashByTypeIndex below).
                byte[] indexKey = ("type:" + eventType + ":" + w.event().hlc() + ":"
                        + java.util.HexFormat.of().formatHex(w.event().hash().toByteArray()))
                        .getBytes(StandardCharsets.UTF_8);
                eventLog.put(indexKey, w.event().hash().toByteArray());
            } catch (RocksDBException e) {
                throw new IOException("event-type index put failed", e);
            }
        }
        return result;
    }

    /**
     * Pre-write dedup-index lookup. Returns the previously-written event hash for this token, or
     * {@code null} if the token has never been used OR if the recorded entry points at an event
     * that is past the current chain head (F1 self-healing : crashed-write orphans are treated as
     * not-found so the caller re-writes them).
     *
     * <p>Value format compatibility :
     * <ul>
     *   <li>32 bytes — legacy v0.4 entry written before TD-016 GC support. The value is the
     *       event hash directly. Recognised on read but NOT eligible for GC (no known
     *       creation time). Pre-F1 ordering, so phantom-hash scenarios cannot arise (idem was
     *       always atomic with payload in pre-F1 WriteBatch). Return as-is.</li>
     *   <li>40 bytes — v0.4-hardening (H3) entry : {@code [8-byte-BE-hlc][32-byte-event-hash]}.
     *       Pre-F1 ordering, no seq stored. Return hash as-is for the same reason as 32-byte.
     *       Legacy entries age out via H3 {@link #pruneIdemIndex}.</li>
     *   <li>48 bytes — F1-hardening entry : {@code [8-byte-BE-hlc][8-byte-BE-seq][32-byte-hash]}.
     *       Post-F1 ordering. The {@code seq} lets us validate the entry is reachable from the
     *       current chain head ; if {@code storedSeq > head.producerSeq()}, the entry is a
     *       crashed-write orphan and we return null so the caller overwrites it cleanly.</li>
     * </ul>
     */
    private EventHash lookupIdemIndex(byte[] idempotencyToken) throws IOException {
        byte[] indexKey = idemIndexKey(idempotencyToken);
        try {
            byte[] value = eventLog.get(indexKey);
            if (value == null) {
                return null;
            }
            // 32-byte legacy value : the bytes ARE the event hash.
            if (value.length == 32) {
                return new EventHash(value);
            }
            // 40-byte H3 hardened value : skip the 8-byte HLC prefix, no seq to validate.
            if (value.length == 40) {
                byte[] hash = new byte[32];
                System.arraycopy(value, 8, hash, 0, 32);
                return new EventHash(hash);
            }
            // 48-byte F1 hardened value : validate stored seq is reachable from head.
            // This closes the phantom-hash scenario : a write that fsync'd payload+idem but
            // crashed before head CAS leaves an idem entry with seq > head.producerSeq().
            // Treating it as not-found makes the caller's retry re-write and overwrite the
            // orphan cleanly, so the dedup gate never returns a hash unreachable from head.
            if (value.length == 48) {
                long storedSeq = 0L;
                for (int i = 8; i < 16; i++) {
                    storedSeq = (storedSeq << 8) | (value[i] & 0xff);
                }
                long headSeq =
                        headStore.getHead(producerId, shardId)
                                .map(ChainHead::producerSeq)
                                .orElse(-1L);
                if (storedSeq > headSeq) {
                    // Orphan from a crashed write — caller should re-write and overwrite.
                    return null;
                }
                byte[] hash = new byte[32];
                System.arraycopy(value, 16, hash, 0, 32);
                return new EventHash(hash);
            }
            throw new IOException(
                    "idempotency-index value has unexpected length " + value.length
                            + " (expected 32 legacy / 40 H3 / 48 F1) for key "
                            + new String(indexKey, StandardCharsets.UTF_8));
        } catch (RocksDBException e) {
            throw new IOException("idempotency-index lookup failed", e);
        }
    }

    /** Build the {@code "idem:<hex(token)>"} key bytes — single source of truth for key shape. */
    private static byte[] idemIndexKey(byte[] idempotencyToken) {
        return ("idem:" + java.util.HexFormat.of().formatHex(idempotencyToken))
                .getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Idem-index value (F1 hardened) : 8-byte BE HLC + 8-byte BE seq + 32-byte event hash.
     * The seq lets {@link #lookupIdemIndex} reject orphan entries past head — the F1
     * self-healing contract that pairs with the reversed write ordering.
     */
    private static byte[] idemIndexValue(long hlc, long seq, EventHash hash) {
        byte[] v = new byte[48];
        for (int i = 7; i >= 0; i--) {
            v[i] = (byte) (hlc & 0xff);
            hlc >>>= 8;
        }
        for (int i = 15; i >= 8; i--) {
            v[i] = (byte) (seq & 0xff);
            seq >>>= 8;
        }
        byte[] hashBytes = hash.toByteArray();
        System.arraycopy(hashBytes, 0, v, 16, 32);
        return v;
    }

    /**
     * TD-016 GC — delete idempotency-index entries whose recorded HLC is older than
     * {@code retentionMillis} milliseconds before now (system wall-clock millis). Returns the
     * number of entries pruned.
     *
     * <p><strong>Safety contract.</strong> Conservative on the boundary : an entry is deleted
     * ONLY if {@code now - entryHlc > retentionMillis} (strictly greater). Equality keeps the
     * entry. Legacy 32-byte entries (pre-hardening) are NEVER deleted — their age is unknown
     * and prematurely deleting them would reopen the duplicate window for tokens still in
     * the upstream replay horizon.
     *
     * <p><strong>Concurrency.</strong> The scan phase runs WITHOUT the writer lock to keep
     * ingestion responsive ; RocksDB iterators take an internal snapshot and are unaffected
     * by concurrent writes. The delete phase runs under {@code synchronized(this)} via a
     * WriteBatch + WriteOptions.setSync(true) so the deletes are durable before return and
     * cannot interleave with a new write to the same key (which would race the dedup gate).
     *
     * <p><strong>Preimage statement.</strong> NOT touched. The dedup index is a side-effect
     * for dedup gating only ; deleting entries does not affect any signed event bytes.
     */
    public long pruneIdemIndex(long retentionMillis) throws IOException {
        if (retentionMillis < 0) {
            throw new IllegalArgumentException("retentionMillis must be >= 0");
        }
        long cutoff = System.currentTimeMillis() - retentionMillis;
        // Scan phase : collect keys to delete. No lock — iterators see a snapshot.
        List<byte[]> toDelete = new ArrayList<>();
        try (RocksIterator it = eventLog.newIterator()) {
            byte[] prefix = "idem:".getBytes(StandardCharsets.UTF_8);
            it.seek(prefix);
            while (it.isValid()) {
                byte[] key = it.key();
                if (key.length < prefix.length || !startsWith(key, prefix)) {
                    break; // moved past the idem: prefix
                }
                byte[] value = it.value();
                // 40-byte H3 hardened OR 48-byte F1 hardened : both carry an 8-byte BE HLC
                // at offset 0. Either is eligible for time-based GC.
                if (value.length == 40 || value.length == 48) {
                    long entryHlc = 0;
                    for (int i = 0; i < 8; i++) {
                        entryHlc = (entryHlc << 8) | (value[i] & 0xff);
                    }
                    if (entryHlc < cutoff) {
                        toDelete.add(key.clone());
                    }
                }
                // 32-byte legacy entries : never collected (unknown age).
                it.next();
            }
        }
        if (toDelete.isEmpty()) {
            return 0L;
        }
        // Delete phase : under the writer lock, durable.
        synchronized (this) {
            try (WriteBatch batch = new WriteBatch();
                    WriteOptions opts = new WriteOptions().setSync(true)) {
                for (byte[] key : toDelete) {
                    batch.delete(key);
                }
                eventLog.write(opts, batch);
            } catch (RocksDBException e) {
                throw new IOException("idempotency-index GC delete failed", e);
            }
        }
        return toDelete.size();
    }

    private static boolean startsWith(byte[] arr, byte[] prefix) {
        if (arr.length < prefix.length) return false;
        for (int i = 0; i < prefix.length; i++) {
            if (arr[i] != prefix[i]) return false;
        }
        return true;
    }

    @Override
    public synchronized WriteResult writeRefEvent(
            ContentRef contentRef, byte[] schemaHash, List<EventHash> intendedAfter)
            throws IOException {
        Objects.requireNonNull(contentRef, "contentRef");
        // v0 : serialise the ContentRef as its hash bytes — the chain stores the reference,
        // not the content. Production-grade encoding would use the protobuf ContentRef wire format.
        byte[] payload = contentRef.toString().getBytes(StandardCharsets.UTF_8);
        return doWriteInternal(payload, schemaHash, intendedAfter, null);
    }

    private WriteResult doWriteInternal(
            byte[] payload, byte[] schemaHash, List<EventHash> intendedAfter,
            byte[] idempotencyToken) throws IOException {
        // v0.2.1 — wrap the write path with a Timer.Sample so we record latency on both
        // success and failure. Counters increment only after the operation classifies.
        Timer.Sample sample = Timer.start();
        try {
            WriteResult result =
                    doWriteInternalUntimed(payload, schemaHash, intendedAfter, idempotencyToken);
            sample.stop(writeEventTimer);
            eventsWrittenCounter.increment();
            return result;
        } catch (IOException | RuntimeException e) {
            sample.stop(writeEventTimer);
            writeEventErrorsCounter.increment();
            throw e;
        }
    }

    private WriteResult doWriteInternalUntimed(
            byte[] payload, byte[] schemaHash, List<EventHash> intendedAfter,
            byte[] idempotencyToken) throws IOException {
        Objects.requireNonNull(payload, "payload");
        Objects.requireNonNull(schemaHash, "schemaHash");
        List<EventHash> intended = intendedAfter == null ? List.of() : List.copyOf(intendedAfter);

        ChainHead prev = headStore.getHead(producerId, shardId).orElse(ChainHead.GENESIS);
        long nextSeq = prev.producerSeq() + (prev.equals(ChainHead.GENESIS) ? 0L : 1L);
        // First write : seq=0. Otherwise seq=prev.seq+1.
        if (prev.equals(ChainHead.GENESIS)) {
            nextSeq = 0L;
        }
        long nowMillis = System.currentTimeMillis();
        long hlc = Math.max(nowMillis, hlcWatermark.get() + 1);
        hlcWatermark.set(hlc);

        EventHash parent = prev.hash();
        byte[] preimage = HashComputer.preimage(parent, hlc, schemaHash, producerKeyFingerprint,
                payload, intended);
        EventHash hash;
        try {
            MessageDigest sha = MessageDigest.getInstance("SHA-256");
            hash = new EventHash(sha.digest(preimage));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
        byte[] signature = signer.sign(preimage);
        CarveEvent event = new CarveEvent(hash, parent, hlc, schemaHash, producerKeyFingerprint,
                payload, signature, intended);

        byte[] key = makeEventKey(nextSeq);
        // F1 — write ordering REVERSED to close the TD-017 chain-head-vs-payload atomicity
        // gap. Pre-F1 : head CAS first (sync=false), then WriteBatch payload+idem (sync=true),
        // then envelope (sync=false). A crash between the CAS and WriteBatch left a dangling
        // head pointing at a non-existent payload ; verifiers reject the chain.
        //
        // F1 ordering :
        //   (1) WriteBatch payload + idem-index on eventLog  (sync=true)
        //   (2) envelopeLog.put  (sync=true — was sync=false)
        //   (3) headStore CAS  (sync=false, unchanged ; durability handled by self-heal)
        //
        // If a crash interrupts between (1)/(2) and (3), the head is still at prev. events/
        // and envelopes/ may have an orphan at seq=nextSeq. The orphan is :
        //   - INVISIBLE to events() readers (iterator bounded by head.producerSeq()).
        //   - OVERWRITTEN by the next successful writeEvent at the same seq key.
        //   - REJECTED by the dedup gate's lookupIdemIndex (48-byte idem value stores seq ;
        //     lookup treats storedSeq > head.producerSeq() as not-found, so a retry with
        //     the same token re-writes rather than returning the orphan's phantom hash).
        // Self-healing chain. Preimage NOT touched — only the write ordering changes ; the
        // chain head's content (hash + seq + hlc) and the payload bytes are unchanged.
        // Phase D.2 — payload-field side-index puts ride in the same atomic batch as the payload
        // + idem-index. Computed AFTER the hash so the index key can carry it ; computed BEFORE
        // opening the WriteBatch so a misbehaving extractor (e.g. throws despite the no-throw
        // contract) crashes early and doesn't leave a half-built batch. With the default
        // NO_OP extractor this is an empty list — byte-identical with pre-D.2.
        List<IndexableFieldExtractor.IndexEntry> indexEntries;
        try {
            indexEntries = payloadFieldExtractor.extract(schemaHash, payload);
            if (indexEntries == null) indexEntries = List.of();
        } catch (RuntimeException e) {
            // The contract says extractors MUST NOT throw. Surface the breach instead of writing
            // an event without its index entries (which would leave an asymmetric chain).
            throw new IOException(
                    "payload-field extractor threw — "
                            + payloadFieldExtractor.getClass().getName()
                            + ": "
                            + e.getMessage(),
                    e);
        }
        try (WriteBatch batch = new WriteBatch();
                WriteOptions writeOpts = new WriteOptions().setSync(true)) {
            batch.put(key, payload);
            if (idempotencyToken != null && idempotencyToken.length > 0) {
                // F1 hardened : value = [8-byte-BE-hlc][8-byte-BE-seq][32-byte-hash] (48 bytes).
                // The seq is what lookupIdemIndex validates against head for self-healing.
                // lookupIdemIndex transparently handles 32-byte legacy, 40-byte H3-hardened,
                // and 48-byte F1-hardened values — backwards-compatible across upgrades.
                batch.put(idemIndexKey(idempotencyToken), idemIndexValue(hlc, nextSeq, hash));
            }
            for (IndexableFieldExtractor.IndexEntry entry : indexEntries) {
                batch.put(payloadFieldIndexKey(schemaHash, entry, hlc, hash), hash.toByteArray());
            }
            eventLog.write(writeOpts, batch);
        } catch (RocksDBException e) {
            throw new IOException("event log write batch failed", e);
        }
        // F1 — envelope put is now sync=true (was sync=false). A pre-F1 crash between the
        // events WriteBatch and the envelope put would leave events/seq present but
        // envelopes/seq missing ; events() then fell back to synthetic-replay whose hashes
        // mismatched the originally-signed values. F1 sync ensures envelope durability
        // matches the events WriteBatch — both visible to readers (after head CAS) or both
        // absent (orphan, invisible).
        try (WriteOptions envelopeOpts = new WriteOptions().setSync(true)) {
            envelopeLog.put(envelopeOpts, key, CarveEventEnvelopeCodec.encode(event));
        } catch (RocksDBException e) {
            throw new IOException("envelope log put failed", e);
        }
        // F1 — head CAS happens LAST. If we crash before this, the orphan payload + envelope
        // + idem-index entry at seq=nextSeq are invisible (events() bound by head, idem
        // lookup seq-validates against head) and will be overwritten on the next write.
        ChainHead nextHead = new ChainHead(hash, nextSeq, hlc);
        boolean swapped = headStore.compareAndSwap(producerId, shardId, prev, nextHead);
        if (!swapped) {
            throw new IOException("concurrent chain extension detected — single-writer contract violated");
        }
        return new WriteResult.Written(event);
    }

    /**
     * Phase D.3 — backfill the payload-field side-index for events that pre-date the writer
     * hook. Walks the existing envelope log via {@link #events()} ; for each event, calls
     * the supplied extractor and writes the resulting {@code idx:} keys directly to the
     * eventLog. Idempotent : re-running on an already-indexed chain overwrites the same keys
     * with the same values (no-op at the engine level).
     *
     * <p>This is a one-shot migration helper, NOT the normal write path. The normal path is
     * {@link #writeEvent} which atomically packs the index puts into the same WriteBatch as
     * the payload. Backfill uses a separate per-event WriteBatch (atomic per event) because
     * there's no payload to bundle with — the envelope already exists.
     *
     * <p>Returns the number of events for which the extractor emitted at least one entry.
     * Events whose schema is unknown to the extractor (or whose extract() returned empty)
     * pass through without contributing.
     */
    public synchronized long backfillPayloadFieldIndex(IndexableFieldExtractor extractor)
            throws IOException {
        Objects.requireNonNull(extractor, "extractor");
        long indexedEvents = 0;
        for (Iterator<CarveEvent> it = events(); it.hasNext(); ) {
            CarveEvent ev = it.next();
            List<IndexableFieldExtractor.IndexEntry> entries;
            try {
                entries = extractor.extract(ev.schemaHash(), ev.payload());
                if (entries == null || entries.isEmpty()) continue;
            } catch (RuntimeException e) {
                throw new IOException(
                        "payload-field extractor threw during backfill at hash="
                                + java.util.HexFormat.of().formatHex(ev.hash().toByteArray())
                                + ": "
                                + e.getMessage(),
                        e);
            }
            try (WriteBatch batch = new WriteBatch();
                    WriteOptions opts = new WriteOptions().setSync(true)) {
                for (IndexableFieldExtractor.IndexEntry entry : entries) {
                    batch.put(
                            payloadFieldIndexKey(ev.schemaHash(), entry, ev.hlc(), ev.hash()),
                            ev.hash().toByteArray());
                }
                eventLog.write(opts, batch);
            } catch (RocksDBException e) {
                throw new IOException("backfill batch write failed", e);
            }
            indexedEvents++;
        }
        return indexedEvents;
    }

    /**
     * Quick check — does the {@code idx:} namespace already contain at least one key ? Callers
     * use this to short-circuit a redundant backfill (idempotent walk is fast on 30 events,
     * but on 100k events the walk is several seconds — better to skip when not needed).
     */
    public boolean hasAnyPayloadFieldIndexEntry() {
        byte[] prefix = "idx:".getBytes(StandardCharsets.UTF_8);
        try (RocksIterator it = eventLog.newIterator()) {
            it.seek(prefix);
            if (!it.isValid()) return false;
            byte[] key = it.key();
            if (key.length < prefix.length) return false;
            for (int i = 0; i < prefix.length; i++) {
                if (key[i] != prefix[i]) return false;
            }
            return true;
        }
    }

    /**
     * Build the RocksDB key for one payload-field index entry. Format mirrors what readers in
     * other modules expect :
     *
     * <pre>
     *   idx:&lt;schema_hash_hex&gt;:&lt;field&gt;:&lt;lowercase_value&gt;:&lt;hlc&gt;:&lt;event_hash_hex&gt;
     * </pre>
     *
     * The value is lowercased here (write side) AND on the read side (case-insensitive lookup).
     * HLC included so prefix-range scans return events in HLC-ascending order without a
     * secondary sort.
     */
    private static byte[] payloadFieldIndexKey(
            byte[] schemaHash, IndexableFieldExtractor.IndexEntry entry, long hlc, EventHash hash) {
        String key =
                "idx:"
                        + java.util.HexFormat.of().formatHex(schemaHash)
                        + ":"
                        + entry.field()
                        + ":"
                        + entry.value().toLowerCase()
                        + ":"
                        + hlc
                        + ":"
                        + java.util.HexFormat.of().formatHex(hash.toByteArray());
        return key.getBytes(StandardCharsets.UTF_8);
    }

    private byte[] makeEventKey(long seq) {
        // 16-byte fixed-width key for ordered iteration: zero-padded seq
        byte[] key = new byte[16];
        for (int i = 15; i >= 0; i--) {
            key[i] = (byte) (seq & 0xff);
            seq >>>= 8;
        }
        return key;
    }

    @Override
    public Iterator<CarveEvent> events() {
        // F1 — iteration is BOUNDED by head.producerSeq(). A transient orphan from a crashed
        // write (payload+envelope present, head still at prev) sits at seq > head.producerSeq()
        // and MUST NOT be returned to readers : it isn't part of the published chain and would
        // contaminate verifier walks. The next successful write overwrites the orphan at the
        // same seq key, restoring consistency.
        final long maxSeq =
                headStore.getHead(producerId, shardId)
                        .map(ChainHead::producerSeq)
                        .orElse(-1L); // -1 → empty chain → no events returned
        // v0.1.1 : prefer the envelope log (full real CarveEvent envelopes). If empty (i.e. data
        // was written by v0.1 code that never populated the envelope CF), fall back to the
        // synthetic-envelope path with a one-shot warning so operators know the returned hashes /
        // signatures are NOT the originally-signed ones.
        if (hasEnvelopes()) {
            RocksIterator it = envelopeLog.newIterator();
            it.seekToFirst();
            return new Iterator<>() {
                @Override public boolean hasNext() {
                    if (!it.isValid()) {
                        it.close();
                        return false;
                    }
                    // F1 bound : keys are makeEventKey(seq) ; sorted order is seq order.
                    // Once we hit a key whose seq exceeds head.producerSeq(), no later key
                    // can be in-range either, so we close out.
                    long seq = parseSeqFromKey(it.key());
                    if (seq > maxSeq) {
                        it.close();
                        return false;
                    }
                    return true;
                }
                @Override public CarveEvent next() {
                    if (!hasNext()) throw new NoSuchElementException();
                    byte[] envelopeBytes = it.value().clone();
                    CarveEvent event = CarveEventEnvelopeCodec.decode(envelopeBytes);
                    it.next();
                    return event;
                }
            };
        }
        // Legacy / back-compat path : envelope log empty. Reconstruct synthetic envelopes from
        // payload-only rows. Real fields (real hash, signature, hlc, schemaHash, intendedAfter)
        // are NOT recoverable here ; callers MUST treat the returned events as payload-only.
        LOG.log(Level.WARNING,
                "RocksDbProducerContext.events() : envelope log at dataDir/envelopes/ is empty;"
                        + " falling back to v0.1 synthetic-envelope replay. Returned event hashes,"
                        + " signatures, schemaHashes, intendedAfter, and HLCs are NOT the originally"
                        + " signed values. Run any new write through this v0.1.1 ProducerContext to"
                        + " start populating the envelope log.");
        RocksIterator it = eventLog.newIterator();
        it.seekToFirst();
        return new Iterator<>() {
            EventHash parent = EventHash.GENESIS;
            long hlc = 0;
            @Override public boolean hasNext() {
                while (it.isValid()) {
                    // Skip non-seq keys (e.g. type-index, idem-index entries)
                    if (it.key().length == 16) {
                        // F1 bound : same head-seq cap as the envelope path.
                        long seq = parseSeqFromKey(it.key());
                        if (seq > maxSeq) {
                            it.close();
                            return false;
                        }
                        return true;
                    }
                    it.next();
                }
                it.close();
                return false;
            }
            @Override public CarveEvent next() {
                if (!hasNext()) throw new NoSuchElementException();
                byte[] payload = it.value().clone();
                hlc++;
                byte[] preimage = HashComputer.preimage(parent, hlc, new byte[32],
                        producerKeyFingerprint, payload, List.of());
                EventHash h;
                try {
                    h = new EventHash(MessageDigest.getInstance("SHA-256").digest(preimage));
                } catch (NoSuchAlgorithmException e) {
                    throw new IllegalStateException(e);
                }
                CarveEvent event = new CarveEvent(h, parent, hlc, new byte[32],
                        producerKeyFingerprint, payload, new byte[0], List.of());
                parent = h;
                it.next();
                return event;
            }
        };
    }

    /** Inverse of {@link #makeEventKey} — reads a 16-byte zero-padded BE seq key. */
    private static long parseSeqFromKey(byte[] key) {
        // makeEventKey writes the long into the low 8 bytes ; the high 8 are zero.
        long seq = 0L;
        for (int i = 8; i < 16; i++) {
            seq = (seq << 8) | (key[i] & 0xff);
        }
        return seq;
    }

    private boolean hasEnvelopes() {
        try (RocksIterator probe = envelopeLog.newIterator()) {
            probe.seekToFirst();
            return probe.isValid();
        }
    }

    @Override
    public void close() throws IOException {
        try { envelopeLog.close(); } catch (Exception ignored) {}
        try { envelopeLogOptions.close(); } catch (Exception ignored) {}
        try { eventLog.close(); } catch (Exception ignored) {}
        try { eventLogOptions.close(); } catch (Exception ignored) {}
        headStore.close();
    }
}
