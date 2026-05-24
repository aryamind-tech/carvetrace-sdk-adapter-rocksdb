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

import java.util.List;

/**
 * Caller-injected extractor of indexable (field, value) pairs from an event payload, used by the
 * payload-field side-index (Phase D — query events by structured payload field).
 *
 * <p>The adapter remains schema-agnostic : it doesn't know what an {@code AiInferenceEvent} looks
 * like, only that the caller can produce a list of indexable pairs for any (schemaHash, payload)
 * tuple it recognises. This keeps the dependency direction clean — sdk-adapter-rocksdb does NOT
 * depend on sdk-java (the decoder module).
 *
 * <p>Implementations live in callers (cli serve, ingestion service). The {@code NO_OP} instance is
 * supplied to {@link RocksDbProducerContext} when no extractor is configured, preserving v0.4
 * behaviour byte-identical to pre-D code paths.
 *
 * <h2>PII consideration</h2>
 *
 * Field values are stored in plaintext inside the RocksDB key (lowercased for case-insensitive
 * lookup). DO NOT emit pairs whose value is PII : the index is immutable + queryable, defeating
 * any downstream redaction. Audit your extractor's output before wiring it.
 *
 * <h2>Atomicity contract (Phase D.2)</h2>
 *
 * {@code RocksDbProducerContext.writeEvent} will call {@link #extract(byte[], byte[])} before
 * building its WriteBatch and put the resulting index entries IN THE SAME BATCH as the payload.
 * Implementations MUST be deterministic + side-effect-free : the same (schemaHash, payload) input
 * yields the same list every time. Otherwise dedup / replay scenarios break.
 */
public interface IndexableFieldExtractor {

    /**
     * Extract indexable (field, value) pairs for a payload tagged with the given schemaHash.
     * Returns the empty list when :
     *
     * <ul>
     *   <li>the schemaHash is unknown to this extractor,
     *   <li>the payload fails to parse,
     *   <li>the schema is known but has no fields configured for indexing.
     * </ul>
     *
     * MUST NOT throw : a malformed payload silently returns an empty list, falling back to no
     * index entries for that event. The event payload itself still writes correctly.
     */
    List<IndexEntry> extract(byte[] schemaHash, byte[] payload);

    /** Single (field, value) index entry. Both strings ; binary fields should be hex-encoded. */
    record IndexEntry(String field, String value) {
        public IndexEntry {
            if (field == null || field.isEmpty()) {
                throw new IllegalArgumentException("field must be non-empty");
            }
            if (value == null) {
                throw new IllegalArgumentException("value must be non-null (use empty string)");
            }
        }
    }

    /** Inert extractor — returns an empty list for every input. Default when none is injected. */
    IndexableFieldExtractor NO_OP = (schemaHash, payload) -> List.of();
}
