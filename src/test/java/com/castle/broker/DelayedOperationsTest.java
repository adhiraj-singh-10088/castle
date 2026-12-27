package com.castle.broker;

import com.castle.protocol.ResponseBody;
import com.castle.storage.PartitionLogs;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The watch list: an operation is checked at registration and re-checked on every
 * append to the partition it watches — and an append to a different partition must
 * not complete it.
 *
 * <p>Run with: {@code mvn -q -Dtest=DelayedOperationsTest test}
 */
class DelayedOperationsTest {

    private static final byte[] OK_BYTES = {1, 2};
    private static final byte[] TIMEOUT_BYTES = {9};
    private static final ResponseBody OK = ResponseBody.of(OK_BYTES);
    private static final ResponseBody TIMEOUT = ResponseBody.of(TIMEOUT_BYTES);

    @Test
    @DisplayName("maybeComplete re-checks only the watchers of the partition that appended")
    void maybeCompleteReleasesWatchersOfThatPartitionOnly() throws IOException {
        DelayedOperations operations = new DelayedOperations();
        AtomicBoolean durable = new AtomicBoolean(false);
        DelayedResponse response = new DelayedResponse(5000, durable::get, () -> OK, () -> TIMEOUT);
        PartitionLogs.Key demo0 = new PartitionLogs.Key("demo", 0);
        PartitionLogs.Key demo1 = new PartitionLogs.Key("demo", 1);

        operations.watch(demo0, response);
        assertFalse(response.isDone());
        assertEquals(1, operations.watcherCount());

        operations.maybeComplete(demo1);            // another partition's append: condition still false
        assertFalse(response.isDone());
        assertEquals(1, operations.watcherCount());

        durable.set(true);
        operations.maybeComplete(demo0);
        assertTrue(response.isDone());
        assertEquals(0, operations.watcherCount(), "a completed response must leave the watch list");
        assertArrayEquals(OK_BYTES, response.await().toByteArray());
    }

    @Test
    @DisplayName("watch checks the condition immediately: an already-durable batch completes at registration")
    void watchCompletesImmediatelyWhenAlreadySatisfied() throws IOException {
        DelayedOperations operations = new DelayedOperations();
        DelayedResponse response = new DelayedResponse(5000, () -> true, () -> OK, () -> TIMEOUT);

        operations.watch(new PartitionLogs.Key("demo", 0), response);
        assertTrue(response.isDone());
        assertEquals(0, operations.watcherCount(), "immediate completion never left a watcher behind");
        assertArrayEquals(OK_BYTES, response.await().toByteArray());
    }

    @Test
    @DisplayName("a timed-out delayed response leaves the watch list with no append — idle polls cannot accumulate")
    void timedOutResponsesLeaveTheWatchListWithoutAnAppend() throws IOException {
        DelayedOperations operations = new DelayedOperations();
        PartitionLogs.Key key = new PartitionLogs.Key("demo", 0);

        for (int poll = 1; poll <= 10; poll++) {
            DelayedResponse response = new DelayedResponse(10, () -> false, () -> OK, () -> TIMEOUT);
            operations.watch(key, response);
            assertEquals(1, operations.watcherCount(), "one live wait while poll " + poll + " is registered");
            assertArrayEquals(TIMEOUT_BYTES, response.await().toByteArray(), "poll " + poll + " expires");
            assertEquals(0, operations.watcherCount(), "poll " + poll + " left no watcher behind");
        }

        // expire() outside await() is the same completion path and must also unwatch.
        DelayedResponse direct = new DelayedResponse(5000, () -> false, () -> OK, () -> TIMEOUT);
        operations.watch(key, direct);
        direct.expire();
        assertEquals(0, operations.watcherCount(), "an expired wait is removed from the watch list");
    }

    @Test
    @DisplayName("maybeComplete without watchers, and after completion, is a harmless no-op")
    void maybeCompleteWithoutWatchersIsANoop() throws IOException {
        DelayedOperations operations = new DelayedOperations();
        PartitionLogs.Key key = new PartitionLogs.Key("demo", 0);
        operations.maybeComplete(key);

        DelayedResponse response = new DelayedResponse(5000, () -> true, () -> OK, () -> TIMEOUT);
        operations.watch(key, response);
        operations.maybeComplete(key);
        operations.maybeComplete(key);
        assertArrayEquals(OK_BYTES, response.await().toByteArray());
    }
}
