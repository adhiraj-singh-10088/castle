package com.castle.protocol;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * The acceptance test for the request header.
 *
 * <p>The fixture is a real ApiVersions v4 request header, byte for byte, as Kafka 3.9 sends it
 * when a client connects: api_key=18, api_version=4, correlation_id=1, client_id="apache-kafka-java".
 *
 * <p>Run with: {@code mvn -q -Dtest=HeaderTest test}
 */
class HeaderTest {

    private static byte[] apiVersionsV4() {
        ByteBuffer b = ByteBuffer.allocate(64);
        b.putShort((short) 18);            // api_key      = ApiVersions
        b.putShort((short) 4);             // api_version  = 4
        b.putInt(1);                       // correlation_id
        b.putShort((short) 17);            // client_id length
        b.put("apache-kafka-java".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        b.putShort((short) 0);             // (start of body)
        byte[] out = new byte[b.position()];
        b.flip();
        b.get(out);
        return out;
    }

    @Test
    @DisplayName("decodes api_key, api_version, correlation_id and client_id")
    void decodesApiVersionsHeader() {
        Header h = Header.decode(apiVersionsV4());
        assertEquals(18, h.apiKey());
        assertEquals(4, h.apiVersion());
        assertEquals(1, h.correlationId());
        assertEquals("apache-kafka-java", h.clientId());
    }

    @Test
    @DisplayName("a client_id length of -1 means null, not an empty string")
    void nullClientId() {
        ByteBuffer b = ByteBuffer.allocate(16);
        b.putShort((short) 0);             // Produce
        b.putShort((short) 9);             // v9
        b.putInt(42);
        b.putShort((short) -1);            // null client id
        byte[] frame = new byte[b.position()];
        b.flip();
        b.get(frame);

        Header h = Header.decode(frame);
        assertEquals(0, h.apiKey());
        assertEquals(9, h.apiVersion());
        assertEquals(42, h.correlationId());
        assertNull(h.clientId());
    }

    @Test
    @DisplayName("leaves the buffer positioned exactly at the body")
    void positionLandsOnBody() {
        ByteBuffer frame = ByteBuffer.wrap(apiVersionsV4());
        Header.parse(frame);
        // header = 2 + 2 + 4 + 2 + 17 = 27 bytes; body begins at 27
        assertEquals(27, frame.position());
    }
}
