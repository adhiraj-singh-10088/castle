package com.castle.broker;

import com.castle.protocol.ByteReader;
import com.castle.protocol.ByteWriter;
import com.castle.protocol.ErrorCode;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * InitProducerId v0–1: the response the idempotent producer needs before it will
 * send anything, pinned against the raw-frame probes of reference Kafka 3.9 on 9093
 * (error 0, fresh producer id per request, epoch 0; NOT_COORDINATOR for a
 * transactional id — castle has no transaction coordinator).
 *
 * <p>Run with: {@code mvn -q -Dtest=InitProducerIdHandlerTest test}
 */
class InitProducerIdHandlerTest {

    @TempDir
    Path tmp;

    private static ByteBuffer request(String transactionalId, int transactionTimeoutMs) {
        return ByteBuffer.wrap(new ByteWriter()
                .string(transactionalId)
                .int32(transactionTimeoutMs)
                .toByteArray());
    }

    private record Answer(int throttleTimeMs, short errorCode, long producerId, short producerEpoch) {
    }

    private static Answer decode(byte[] body) {
        ByteReader r = new ByteReader(ByteBuffer.wrap(body));
        Answer answer = new Answer(r.int32(), r.int16(), r.int64(), r.int16());
        assertEquals(0, r.remaining());
        return answer;
    }

    @Test
    @DisplayName("v1 with a null transactional id: error 0, a fresh producer id, epoch 0")
    void nullTransactionalIdGetsAFreshProducerId() throws Exception {
        try (BrokerState state = BrokerState.singleBroker("127.0.0.1", 9092, tmp)) {
            Answer answer = decode(InitProducerIdHandler.handle((short) 1, request(null, 60000), state));
            assertEquals(0, answer.throttleTimeMs());
            assertEquals(ErrorCode.NONE.code(), answer.errorCode());
            assertEquals(0L, answer.producerId());
            assertEquals(0, answer.producerEpoch());
        }
    }

    @Test
    @DisplayName("every request gets the next producer id; v0 and v1 answer the same shape")
    void producerIdsAreUnique() throws Exception {
        try (BrokerState state = BrokerState.singleBroker("127.0.0.1", 9092, tmp)) {
            assertEquals(0L, decode(InitProducerIdHandler.handle((short) 1, request(null, 60000), state)).producerId());
            assertEquals(1L, decode(InitProducerIdHandler.handle((short) 1, request(null, 60000), state)).producerId());
            Answer v0 = decode(InitProducerIdHandler.handle((short) 0, request(null, 60000), state));
            assertEquals(2L, v0.producerId());
            assertEquals(ErrorCode.NONE.code(), v0.errorCode());
            assertEquals(0, v0.producerEpoch());
        }
    }

    @Test
    @DisplayName("a transactional id gets NOT_COORDINATOR (16) — castle is not a transaction coordinator")
    void transactionalIdIsNotCoordinator() throws Exception {
        try (BrokerState state = BrokerState.singleBroker("127.0.0.1", 9092, tmp)) {
            for (short version = 0; version <= 1; version++) {
                Answer answer = decode(InitProducerIdHandler.handle(version,
                        request("castle-txn", 60000), state));
                assertEquals(0, answer.throttleTimeMs());
                assertEquals(ErrorCode.NOT_COORDINATOR.code(), answer.errorCode());
                assertEquals(-1L, answer.producerId());
                assertEquals(-1, answer.producerEpoch());
            }
        }
    }
}
