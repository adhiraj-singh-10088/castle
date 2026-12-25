package com.castle.record;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;

/**
 * The golden-byte fixture: the first 128 bytes of the reference broker's
 * {@code castle-week3-0} segment — one magic-2 batch, 3 records. Regeneration command
 * documented in {@code docs/02-record-batch.md}; the file itself is never hand-edited.
 */
final class RecordBatchFixture {

    static final byte[] BYTES = load();

    private RecordBatchFixture() {
    }

    static byte[] bytes() {
        return BYTES.clone();
    }

    private static byte[] load() {
        try (InputStream in = RecordBatchFixture.class.getResourceAsStream("/fixtures/record-batch-v2.bin")) {
            if (in == null) {
                throw new IllegalStateException("fixture missing: src/test/resources/fixtures/record-batch-v2.bin");
            }
            return in.readAllBytes();
        } catch (IOException e) {
            throw new UncheckedIOException("cannot read record-batch-v2.bin fixture", e);
        }
    }
}
