package com.castle.broker;

import com.castle.protocol.ByteReader;
import com.castle.protocol.ByteWriter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * FindCoordinator v0–2: one broker answers for every group key, the v0/v1 response
 * shapes differ by throttle and error_message, and the error values are pinned
 * against reference Kafka 3.9 raw probes on 9093 (28 Dec): success carries the literal
 * "NONE" message, a transactional lookup gets NOT_COORDINATOR (16), an unknown
 * key_type gets INVALID_REQUEST (42).
 *
 * <p>Run with: {@code mvn -q -Dtest=FindCoordinatorHandlerTest test}
 */
class FindCoordinatorHandlerTest {

    @TempDir
    Path tmp;

    private BrokerState state;

    @BeforeEach
    void setUp() throws Exception {
        state = BrokerState.singleBroker("127.0.0.1", 9092, tmp);
    }

    @AfterEach
    void tearDown() throws IOException {
        state.close();
    }

    private static ByteBuffer request(short version, String key, int keyType) {
        ByteWriter w = new ByteWriter();
        w.string(key);
        if (version >= 1) {
            w.int8(keyType);
        }
        return ByteBuffer.wrap(w.toByteArray());
    }

    private record Resp(int error, String errorMessage, int nodeId, String host, int port) {
    }

    private static Resp parse(short version, byte[] body) {
        ByteReader r = new ByteReader(ByteBuffer.wrap(body));
        if (version >= 1) {
            assertEquals(0, r.int32());                  // throttle_time_ms
        }
        int error = r.int16();
        String message = version >= 1 ? r.string() : null;
        int nodeId = r.int32();
        String host = r.string();
        int port = r.int32();
        assertEquals(0, r.remaining());
        return new Resp(error, message, nodeId, host, port);
    }

    @Test
    @DisplayName("v0: error, node, host, port — no throttle, no error_message")
    void v0Shape() {
        Resp resp = parse((short) 0, FindCoordinatorHandler.handle((short) 0,
                request((short) 0, "castle-group", 0), state));
        assertEquals(0, resp.error());
        assertNull(resp.errorMessage());
        assertEquals(1, resp.nodeId());
        assertEquals("127.0.0.1", resp.host());
        assertEquals(9092, resp.port());
    }

    @Test
    @DisplayName("v1 and v2: throttle 0 and Kafka's literal \"NONE\" error message on success")
    void v1AndV2Shapes() {
        for (short version : List.of((short) 1, (short) 2)) {
            Resp resp = parse(version, FindCoordinatorHandler.handle(version,
                    request(version, "castle-group", 0), state));
            assertEquals(0, resp.error());
            assertEquals("NONE", resp.errorMessage());
            assertEquals(1, resp.nodeId());
            assertEquals("127.0.0.1", resp.host());
            assertEquals(9092, resp.port());
        }
    }

    @Test
    @DisplayName("empty key still resolves: Kafka answers 0 for an empty group key (pinned on 9093)")
    void emptyKeyResolves() {
        Resp resp = parse((short) 2, FindCoordinatorHandler.handle((short) 2,
                request((short) 2, "", 0), state));
        assertEquals(0, resp.error());
        assertEquals(1, resp.nodeId());
    }

    @Test
    @DisplayName("transactional key_type 1: NOT_COORDINATOR (16) with the Kafka message, no node")
    void transactionLookupIsNotCoordinator() {
        Resp resp = parse((short) 2, FindCoordinatorHandler.handle((short) 2,
                request((short) 2, "tx-1", 1), state));
        assertEquals(16, resp.error());
        assertEquals("This is not the correct coordinator.", resp.errorMessage());
        assertEquals(-1, resp.nodeId());
        assertEquals("", resp.host());
        assertEquals(-1, resp.port());
    }

    @Test
    @DisplayName("unknown key_type: INVALID_REQUEST (42), as Kafka 3.9 answered the probe")
    void unknownKeyTypeIsInvalidRequest() {
        Resp resp = parse((short) 2, FindCoordinatorHandler.handle((short) 2,
                request((short) 2, "group", 7), state));
        assertEquals(42, resp.error());
        assertFalse(resp.errorMessage().isEmpty());
        assertEquals(-1, resp.nodeId());
        assertEquals("", resp.host());
        assertEquals(-1, resp.port());
    }
}
