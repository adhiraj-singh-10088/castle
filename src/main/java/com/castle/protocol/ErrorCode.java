package com.castle.protocol;

import java.util.HashMap;
import java.util.Map;

/**
 * The Kafka error codes this broker can return — code and retriable flag, mirroring
 * Kafka's {@code Errors.java} for exactly the codes castle speaks. The name is the
 * enum constant name, same as Kafka's.
 *
 * <p>On the wire an error is just an int16; the enum exists so the code and the
 * retriable flag are looked up in one place instead of being re-derived at every
 * call site. The retriable flag is Kafka's, not a castle policy decision: it says
 * whether the <i>client</i> may retry and expect a different result later. The
 * flag is pinned against the client library itself (Errors.forCode(code).exception()
 * instanceof RetriableException) — which revised two flags that had been asserted
 * from memory in Week 2: CORRUPT_MESSAGE and UNKNOWN_TOPIC_OR_PARTITION are
 * retriable in Kafka, their exception types extend RetriableException.
 */
public enum ErrorCode {

    NONE(0, false),
    OFFSET_OUT_OF_RANGE(1, false),
    CORRUPT_MESSAGE(2, true),
    UNKNOWN_TOPIC_OR_PARTITION(3, true),
    NOT_LEADER_OR_FOLLOWER(6, true),
    REQUEST_TIMED_OUT(7, true),
    OFFSET_METADATA_TOO_LARGE(12, false),
    NOT_COORDINATOR(16, true),
    INVALID_REQUIRED_ACKS(21, false),
    ILLEGAL_GENERATION(22, false),
    INCONSISTENT_GROUP_PROTOCOL(23, false),
    INVALID_GROUP_ID(24, false),
    UNKNOWN_MEMBER_ID(25, false),
    INVALID_SESSION_TIMEOUT(26, false),
    REBALANCE_IN_PROGRESS(27, false),
    UNSUPPORTED_VERSION(35, false),
    TOPIC_ALREADY_EXISTS(36, false),
    INVALID_PARTITIONS(37, false),
    INVALID_REPLICATION_FACTOR(38, false),
    INVALID_REQUEST(42, false),
    KAFKA_STORAGE_ERROR(56, true),
    MEMBER_ID_REQUIRED(79, false),
    FENCED_INSTANCE_ID(82, false);

    private static final Map<Short, ErrorCode> BY_CODE = new HashMap<>();

    static {
        for (ErrorCode error : values()) {
            ErrorCode previous = BY_CODE.put(error.code, error);
            if (previous != null) {
                throw new IllegalStateException("duplicate error code: " + error.code);
            }
        }
    }

    private final short code;
    private final boolean retriable;

    ErrorCode(int code, boolean retriable) {
        this.code = (short) code;
        this.retriable = retriable;
    }

    public short code() {
        return code;
    }

    // The wire name is the enum constant name — Kafka's Errors.java names both.
    // Enum.name() is final, so the constant spelling IS the canonical name.

    /** Whether Kafka's client is allowed to retry on this error. */
    public boolean retriable() {
        return retriable;
    }

    /** The error for a wire code, or null when the code is not one castle speaks. */
    public static ErrorCode forCode(short code) {
        return BY_CODE.get(code);
    }

    /** Value to write with {@link ByteWriter#int16(int)}: the code, as a short. */
    public int wire() {
        return code;
    }
}
