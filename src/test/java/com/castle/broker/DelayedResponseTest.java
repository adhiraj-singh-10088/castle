package com.castle.broker;

import com.castle.protocol.ResponseBody;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The delayed-response primitive: a condition, a deadline, and the body released
 * once — success when the condition holds, timeout when the deadline arrives first.
 *
 * <p>Run with: {@code mvn -q -Dtest=DelayedResponseTest test}
 */
class DelayedResponseTest {

    private static final byte[] OK_BYTES = {1, 2};
    private static final byte[] TIMEOUT_BYTES = {9};
    private static final ResponseBody OK = ResponseBody.of(OK_BYTES);
    private static final ResponseBody TIMEOUT = ResponseBody.of(TIMEOUT_BYTES);

    @Test
    @DisplayName("tryComplete is false while the condition is false, and releases the success body once it holds")
    void completesWhenConditionHolds() throws IOException {
        AtomicBoolean durable = new AtomicBoolean(false);
        DelayedResponse response = new DelayedResponse(5000, durable::get, () -> OK, () -> TIMEOUT);

        assertFalse(response.tryComplete());
        assertFalse(response.isDone());
        durable.set(true);
        assertTrue(response.tryComplete());
        assertTrue(response.isDone());
        assertTrue(response.tryComplete(), "already complete — still reports true, never replaces the body");
        assertArrayEquals(OK_BYTES, response.await().toByteArray());
    }

    @Test
    @DisplayName("await returns the timeout body at the deadline, bounded by it")
    void expiresAtTheDeadline() throws IOException {
        DelayedResponse response = new DelayedResponse(40, () -> false, () -> OK, () -> TIMEOUT);

        long start = System.nanoTime();
        byte[] body = response.await().toByteArray();
        long elapsedMs = (System.nanoTime() - start) / 1_000_000;

        assertArrayEquals(TIMEOUT_BYTES, body);
        assertTrue(response.isDone());
        assertTrue(elapsedMs < 2000, "the wait must be bounded by the deadline, took " + elapsedMs + " ms");
    }

    @Test
    @DisplayName("the first completion fixes the body: expiry wins over a late condition")
    void expiryWinsOverALateCondition() throws IOException {
        AtomicBoolean durable = new AtomicBoolean(false);
        DelayedResponse response = new DelayedResponse(5000, durable::get, () -> OK, () -> TIMEOUT);

        response.expire();
        durable.set(true);
        assertTrue(response.tryComplete(), "already expired — tryComplete reports done without replacing it");
        assertArrayEquals(TIMEOUT_BYTES, response.await().toByteArray());
    }

    @Test
    @DisplayName("a zero timeout expires at once if no one completed the operation first")
    void zeroTimeoutExpiresImmediately() throws IOException {
        DelayedResponse response = new DelayedResponse(0, () -> false, () -> OK, () -> TIMEOUT);
        assertArrayEquals(TIMEOUT_BYTES, response.await().toByteArray());
    }

    @Test
    @DisplayName("await wakes as soon as another thread completes the condition")
    void awaitWakesOnCompletion() throws Exception {
        AtomicBoolean durable = new AtomicBoolean(false);
        DelayedResponse response = new DelayedResponse(5000, durable::get, () -> OK, () -> TIMEOUT);

        CompletableFuture<byte[]> awaited = CompletableFuture.supplyAsync(() -> {
            try {
                return response.await().toByteArray();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });
        Thread.sleep(30);
        long releasedAt = System.nanoTime();
        durable.set(true);
        assertTrue(response.tryComplete());

        assertArrayEquals(OK_BYTES, awaited.get(2, TimeUnit.SECONDS));
        long wakeMs = (System.nanoTime() - releasedAt) / 1_000_000;
        assertTrue(wakeMs < 2000, "completion must wake the waiter promptly, took " + wakeMs + " ms");
    }
}
