package com.castle.protocol;

import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.protocol.Errors;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The error enum is castle's mirror of Kafka's Errors.java for the codes castle
 * returns — the codes, the names and the retriable flags are Kafka's facts, so the
 * test pins them against the client library rather than against castle's opinion.
 */
class ErrorCodeTest {

    @Test
    @DisplayName("codes match Kafka 3.9 Errors.java")
    void codesMatchKafka() {
        assertEquals(0, ErrorCode.NONE.code());
        assertEquals(1, ErrorCode.OFFSET_OUT_OF_RANGE.code());
        assertEquals(2, ErrorCode.CORRUPT_MESSAGE.code());
        assertEquals(3, ErrorCode.UNKNOWN_TOPIC_OR_PARTITION.code());
        assertEquals(6, ErrorCode.NOT_LEADER_OR_FOLLOWER.code());
        assertEquals(7, ErrorCode.REQUEST_TIMED_OUT.code());
        assertEquals(12, ErrorCode.OFFSET_METADATA_TOO_LARGE.code());
        assertEquals(16, ErrorCode.NOT_COORDINATOR.code());
        assertEquals(21, ErrorCode.INVALID_REQUIRED_ACKS.code());
        assertEquals(22, ErrorCode.ILLEGAL_GENERATION.code());
        assertEquals(23, ErrorCode.INCONSISTENT_GROUP_PROTOCOL.code());
        assertEquals(24, ErrorCode.INVALID_GROUP_ID.code());
        assertEquals(25, ErrorCode.UNKNOWN_MEMBER_ID.code());
        assertEquals(26, ErrorCode.INVALID_SESSION_TIMEOUT.code());
        assertEquals(27, ErrorCode.REBALANCE_IN_PROGRESS.code());
        assertEquals(35, ErrorCode.UNSUPPORTED_VERSION.code());
        assertEquals(36, ErrorCode.TOPIC_ALREADY_EXISTS.code());
        assertEquals(37, ErrorCode.INVALID_PARTITIONS.code());
        assertEquals(38, ErrorCode.INVALID_REPLICATION_FACTOR.code());
        assertEquals(42, ErrorCode.INVALID_REQUEST.code());
        assertEquals(56, ErrorCode.KAFKA_STORAGE_ERROR.code());
        assertEquals(79, ErrorCode.MEMBER_ID_REQUIRED.code());
        assertEquals(82, ErrorCode.FENCED_INSTANCE_ID.code());
    }

    @Test
    @DisplayName("retriable flag matches Kafka 3.9: the client's exception is a RetriableException iff the flag is set")
    void retriableFlagMatchesKafka() {
        for (ErrorCode error : ErrorCode.values()) {
            boolean kafkaRetriable = Errors.forCode(error.code()).exception() instanceof RetriableException;
            assertEquals(kafkaRetriable, error.retriable(),
                    error.name() + " retriable flag disagrees with Kafka's Errors.java");
        }
        // The write-path errors that arrived in Week 4 are the retriable ones.
        assertTrue(ErrorCode.REQUEST_TIMED_OUT.retriable());
        assertTrue(ErrorCode.KAFKA_STORAGE_ERROR.retriable());
        assertTrue(ErrorCode.CORRUPT_MESSAGE.retriable());
        assertTrue(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION.retriable());
        assertFalse(ErrorCode.INVALID_REQUIRED_ACKS.retriable());
    }

    @Test
    @DisplayName("forCode round-trips every code and returns null for unknown ones")
    void forCodeRoundTrips() {
        for (ErrorCode error : ErrorCode.values()) {
            assertSame(error, ErrorCode.forCode(error.code()));
        }
        assertNull(ErrorCode.forCode((short) 999));
    }

    @Test
    @DisplayName("wire() yields the int16 value the response actually carries")
    void wireIsTheCode() {
        assertTrue(ErrorCode.NONE.wire() == 0);
        assertTrue(ErrorCode.TOPIC_ALREADY_EXISTS.wire() == 36);
        // shorts on the wire, so 36 must survive the short cast untouched
        assertEquals(36, (short) ErrorCode.TOPIC_ALREADY_EXISTS.wire());
    }
}
