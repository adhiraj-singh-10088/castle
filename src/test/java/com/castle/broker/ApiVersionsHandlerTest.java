package com.castle.broker;

import com.castle.protocol.ByteReader;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ApiVersions: the v0–2 answers and the v0-format UNSUPPORTED_VERSION reply for newer requests.
 *
 * <p>Run with: {@code mvn -q -Dtest=ApiVersionsHandlerTest test}
 */
class ApiVersionsHandlerTest {

    @Test
    @DisplayName("v2 lists all 13 APIs and ends with throttle_time_ms")
    void v2ListsEveryApi() {
        ByteReader r = new ByteReader(ByteBuffer.wrap(ApiVersionsHandler.handle((short) 2)));
        assertEquals(0, r.int16());
        int count = r.arrayCount();
        assertEquals(13, count);
        boolean sawApiVersions = false;
        for (int i = 0; i < count; i++) {
            short key = r.int16();
            short min = r.int16();
            short max = r.int16();
            if (key == 18) {
                sawApiVersions = true;
                assertEquals(0, min);
                assertEquals(2, max);
            }
        }
        assertTrue(sawApiVersions);
        assertEquals(0, r.int32());          // throttle_time_ms
        assertEquals(0, r.remaining());
    }

    @Test
    @DisplayName("v0 has no throttle field; v1 does")
    void throttleAppearsInV1() {
        ByteReader v0 = new ByteReader(ByteBuffer.wrap(ApiVersionsHandler.handle((short) 0)));
        v0.int16();
        int count = v0.arrayCount();
        for (int i = 0; i < count; i++) {
            v0.int16();
            v0.int16();
            v0.int16();
        }
        assertEquals(0, v0.remaining());   // nothing after the list in v0

        ByteReader v1 = new ByteReader(ByteBuffer.wrap(ApiVersionsHandler.handle((short) 1)));
        v1.int16();
        int count1 = v1.arrayCount();
        for (int i = 0; i < count1; i++) {
            v1.int16();
            v1.int16();
            v1.int16();
        }
        assertEquals(0, v1.int32());       // throttle_time_ms present in v1
        assertEquals(0, v1.remaining());
    }

    @Test
    @DisplayName("v4 (flexible) gets error 35 in a v0-format body, with the api list")
    void unsupportedVersionGetsV0FormatBody() {
        ByteReader r = new ByteReader(ByteBuffer.wrap(ApiVersionsHandler.handle((short) 4)));
        assertEquals(35, r.int16());       // UNSUPPORTED_VERSION
        assertEquals(13, r.arrayCount());
        for (int i = 0; i < 13; i++) {
            r.int16();
            r.int16();
            r.int16();
        }
        assertEquals(0, r.remaining());    // no throttle field in the v0 shape
    }
}
