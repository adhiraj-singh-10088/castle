package com.castle.broker;

import com.castle.protocol.ByteReader;
import com.castle.protocol.ByteWriter;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * CreateTopics v4: create, duplicate, validate-only, bad replication factor.
 *
 * <p>Run with: {@code mvn -q -Dtest=CreateTopicsHandlerTest test}
 */
class CreateTopicsHandlerTest {

    @TempDir
    Path tmp;

    private BrokerState state() throws Exception {
        return BrokerState.singleBroker("127.0.0.1", 9092, tmp);
    }

    private static ByteBuffer requestV4(String name, int partitions, short replicationFactor,
                                        boolean validateOnly) {
        ByteWriter w = new ByteWriter();
        w.int32(1);                        // one topic
        w.string(name);
        w.int32(partitions);
        w.int16(replicationFactor);
        w.int32(0);                        // assignments
        w.int32(0);                        // configs
        w.int32(30000);                    // timeout_ms
        w.bool(validateOnly);
        return ByteBuffer.wrap(w.toByteArray());
    }

    @Test
    @DisplayName("creates the topic with the requested partition count")
    void createsTopic() throws Exception {
        BrokerState state = state();

        ByteReader r = new ByteReader(ByteBuffer.wrap(CreateTopicsHandler.handle(
                (short) 4, requestV4("demo", 3, (short) 1, false), state)));

        assertEquals(0, r.int32());        // throttle_time_ms
        assertEquals(1, r.arrayCount());
        assertEquals("demo", r.string());
        assertEquals(0, r.int16());        // NONE
        assertNull(r.string());            // error message
        assertEquals(0, r.remaining());

        assertNotNull(state.topics().get("demo"));
        assertEquals(3, state.topics().get("demo").partitions());
    }

    @Test
    @DisplayName("a duplicate name gets error 36 with a message")
    void duplicateIsError36() throws Exception {
        BrokerState state = state();
        state.topics().create("demo", 1);

        ByteReader r = new ByteReader(ByteBuffer.wrap(CreateTopicsHandler.handle(
                (short) 4, requestV4("demo", 3, (short) 1, false), state)));
        r.int32();
        assertEquals(1, r.arrayCount());
        assertEquals("demo", r.string());
        assertEquals(36, r.int16());       // TOPIC_ALREADY_EXISTS
        assertNotNull(r.string());
    }

    @Test
    @DisplayName("validate_only answers NONE but does not create anything")
    void validateOnlyDoesNotCreate() throws Exception {
        BrokerState state = state();

        ByteReader r = new ByteReader(ByteBuffer.wrap(CreateTopicsHandler.handle(
                (short) 4, requestV4("ghost", 1, (short) 1, true), state)));
        r.int32();
        assertEquals(1, r.arrayCount());
        assertEquals("ghost", r.string());
        assertEquals(0, r.int16());
        assertNull(r.string());
        assertNull(state.topics().get("ghost"));
    }

    @Test
    @DisplayName("replication factor 2 is refused on a single-broker cluster")
    void badReplicationFactorIsError38() throws Exception {
        BrokerState state = state();

        ByteReader r = new ByteReader(ByteBuffer.wrap(CreateTopicsHandler.handle(
                (short) 4, requestV4("wide", 1, (short) 2, false), state)));
        r.int32();
        assertEquals(1, r.arrayCount());
        assertEquals("wide", r.string());
        assertEquals(38, r.int16());       // INVALID_REPLICATION_FACTOR
        assertNull(state.topics().get("wide"));
    }
}
