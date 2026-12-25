package com.castle.record;

import java.util.List;

/**
 * One decoded inner record of a magic-2 batch.
 *
 * <p>{@code offset} and {@code timestamp} are the absolute values in the enclosing
 * batch's coordinate system: {@code baseOffset + offsetDelta} and
 * {@code baseTimestamp + timestampDelta}. The deltas are kept too, because the batch
 * header carries {@code lastOffsetDelta} and the round trip is the record-format
 * invariant being tested. {@code key} or {@code value} may be {@code null} — the
 * varint length {@code -1}, on the wire a single 0x01 byte.
 *
 * <p>This type exists for validation, tests and dump tooling. The broker's write path
 * never constructs it: appending a batch must not decode its records.
 */
public record DefaultRecord(
        long offset,
        int offsetDelta,
        long timestamp,
        long timestampDelta,
        int attributes,
        byte[] key,
        byte[] value,
        List<Header> headers) {

    /** A record header: UTF-8 key and opaque value, both length-prefixed with varints. */
    public record Header(String key, byte[] value) {
    }

    /** The key as UTF-8 text, or {@code null} when the key itself is null. */
    public String keyAsString() {
        return key == null ? null : new String(key, java.nio.charset.StandardCharsets.UTF_8);
    }

    /** The value as UTF-8 text, or {@code null} when the value itself is null. */
    public String valueAsString() {
        return value == null ? null : new String(value, java.nio.charset.StandardCharsets.UTF_8);
    }

    /** The dump-log style single line for this record. */
    public String describe() {
        return "offset: " + offset
                + " CreateTime: " + timestamp
                + " keySize: " + (key == null ? -1 : key.length)
                + " valueSize: " + (value == null ? -1 : value.length)
                + " headerKeys: [" + headerNames() + "]"
                + (value == null ? "" : " payload: " + valueAsString());
    }

    private String headerNames() {
        StringBuilder names = new StringBuilder();
        for (int i = 0; i < headers.size(); i++) {
            if (i > 0) {
                names.append(", ");
            }
            names.append(headers.get(i).key());
        }
        return names.toString();
    }
}
