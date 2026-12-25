package com.castle.record;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;

import org.junit.jupiter.api.Test;

import com.castle.protocol.ErrorCode;

/**
 * Row Fri 25: the CRC-32C check. The fixture is the real captured batch; flipping one
 * covered byte must invalidate it, and flipping baseOffset — the field the broker
 * rewrites on append — must not. A failed check is what the produce path maps to
 * {@code CORRUPT_MESSAGE} (code 2) in the response.
 */
class RecordBatchCrcTest {

    private static final byte[] FIXTURE = RecordBatchFixture.bytes();

    @Test
    void theCapturedBatchVerifies() throws IOException {
        assertTrue(RecordBatch.parse(FIXTURE).verifyCrc());
    }

    @Test
    void flippingAnyCoveredByteBreaksTheCrc() throws IOException {
        // Every byte from attributes (21) to the end of the records (128) is CRC scope.
        int[] probeOffsets = {21, 22, 23, 35, 43, 57, 61, 80, 100, 127};
        for (int offset : probeOffsets) {
            byte[] flipped = FIXTURE.clone();
            flipped[offset] ^= 0x01;
            RecordBatch batch = RecordBatch.parse(flipped);
            assertFalse(batch.verifyCrc(), "byte " + offset + " is inside the CRC scope");
        }
    }

    @Test
    void rewritingBaseOffsetDoesNotBreakTheCrc() throws IOException {
        // The broker assigns baseOffset per batch on append; the CRC must survive it.
        byte[] assigned = FIXTURE.clone();
        assigned[4] = 0x00;
        assigned[5] = 0x10; // baseOffset = 0x00100000 = 1048576, big-endian
        assigned[6] = 0x00;
        assigned[7] = 0x00;
        assertTrue(RecordBatch.parse(assigned).verifyCrc(),
                "baseOffset sits before the attributes field, outside the CRC scope");
        assertEquals(1048576L, RecordBatch.parse(assigned).baseOffset());
    }

    @Test
    void aFailedCrcMapsToCorruptMessage() {
        // The error code the broker answers a corrupt batch with — Kafka's Errors.java
        // pins it at 2, and its exception type (CorruptRecordException) extends
        // RetriableException, so the retriable flag is true.
        assertSame(ErrorCode.CORRUPT_MESSAGE, ErrorCode.forCode((short) 2));
        assertEquals(2, ErrorCode.CORRUPT_MESSAGE.code());
        assertTrue(ErrorCode.CORRUPT_MESSAGE.retriable());
    }
}
