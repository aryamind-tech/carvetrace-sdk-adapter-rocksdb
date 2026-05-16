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

import com.carvetrace.protocol.event.CarveEvent;
import com.carvetrace.protocol.event.EventHash;
import com.carvetrace.protocol.event.MultiPartyMode;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Binary codec for persisting full {@link CarveEvent} envelopes in the
 * {@code dataDir/envelopes/} RocksDB. v0.1.1 storage format — single-party (mode {@code NONE})
 * only. Multi-party envelopes (REQUIRED_ALL, THRESHOLD) are out of scope for the v0 envelope-CF
 * storage and would throw at encode time.
 *
 * <p>Wire layout :
 *
 * <pre>
 *   [1 byte version=1]
 *   [8 bytes hlc, big-endian]
 *   [32 bytes hash]
 *   [32 bytes parentHash]
 *   [32 bytes schemaHash]
 *   [32 bytes producerKeyFingerprint]
 *   [4 bytes payloadLen, big-endian]
 *   [payloadLen bytes payload]
 *   [4 bytes signatureLen, big-endian]
 *   [signatureLen bytes signature]
 *   [4 bytes intendedAfterCount, big-endian]
 *   [intendedAfterCount * 32 bytes EventHash]
 * </pre>
 *
 * <p>Cross-impl harness invariant : this codec is INTERNAL to the Java adapter (NOT covered by
 * the 28-fixture cross-impl harness, which targets the on-the-wire {@code .ctp} format). The
 * codec is exposed as {@code public} so external readers like {@code RocksDbCarveDataReader}
 * in {@code carvetrace-cli} can decode envelopes without going through {@link
 * RocksDbProducerContext}.
 */
public final class CarveEventEnvelopeCodec {

    public static final byte VERSION = 1;

    private CarveEventEnvelopeCodec() {}

    public static byte[] encode(CarveEvent event) {
        Objects.requireNonNull(event, "event");
        if (event.multiPartyMode() != MultiPartyMode.NONE) {
            throw new IllegalArgumentException(
                    "v0.1 envelope codec only supports single-party events ; got multi-party mode "
                            + event.multiPartyMode());
        }
        byte[] payload = event.payload();
        byte[] sig = event.producerSignature();
        List<EventHash> intended = event.intendedAfter();
        int size = 1 + 8 + 32 + 32 + 32 + 32 + 4 + payload.length + 4 + sig.length + 4
                + intended.size() * 32;
        ByteBuffer buf = ByteBuffer.allocate(size);
        buf.put(VERSION);
        buf.putLong(event.hlc());
        buf.put(event.hash().toByteArray());
        buf.put(event.parentHash().toByteArray());
        buf.put(event.schemaHash());
        buf.put(event.producerKeyFingerprint());
        buf.putInt(payload.length);
        buf.put(payload);
        buf.putInt(sig.length);
        buf.put(sig);
        buf.putInt(intended.size());
        for (EventHash h : intended) {
            buf.put(h.toByteArray());
        }
        return buf.array();
    }

    public static CarveEvent decode(byte[] bytes) {
        Objects.requireNonNull(bytes, "bytes");
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        byte v = buf.get();
        if (v != VERSION) {
            throw new IllegalStateException(
                    "unsupported envelope codec version " + v + " (this codec writes v" + VERSION + ")");
        }
        long hlc = buf.getLong();
        byte[] hash = new byte[32]; buf.get(hash);
        byte[] parent = new byte[32]; buf.get(parent);
        byte[] schemaHash = new byte[32]; buf.get(schemaHash);
        byte[] producerKeyFingerprint = new byte[32]; buf.get(producerKeyFingerprint);
        int payloadLen = buf.getInt();
        byte[] payload = new byte[payloadLen]; buf.get(payload);
        int sigLen = buf.getInt();
        byte[] sig = new byte[sigLen]; buf.get(sig);
        int intendedCount = buf.getInt();
        List<EventHash> intended = new ArrayList<>(intendedCount);
        for (int i = 0; i < intendedCount; i++) {
            byte[] h = new byte[32];
            buf.get(h);
            intended.add(new EventHash(h));
        }
        return new CarveEvent(
                new EventHash(hash),
                new EventHash(parent),
                hlc,
                schemaHash,
                producerKeyFingerprint,
                payload,
                sig,
                intended);
    }
}
