package com.castle.broker;

import com.castle.storage.PartitionLogs;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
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

    private static final byte[] OK = {1, 2};
    private static final byte[] TIMEOUT = {9};

    @Test
    @DisplayName("maybeComplete re-checks only the watchers of the partition that appended")
    void maybeCompleteReleasesWatchersOfThatPartitionOnly() {
        DelayedOperations operations = new DelayedOperations();
        AtomicBoolean durable = new AtomicBoolean(false);
        DelayedResponse response = new DelayedResponse(5000, durable::get, () -> OK, () -> TIMEOUT);
        PartitionLogs.Key demo0 = new PartitionLogs.Key("demo", 0);
        PartitionLogs.Key demo1 = new PartitionLogs.Key("demo", 1);

        operations.watch(demo0, response);
        assertFalse(response.isDone());

        operations.maybeComplete(demo1);            // another partition's append: condition still false
        assertFalse(response.isDone());

        durable.set(true);
        operations.maybeComplete(demo0);
        assertTrue(response.isDone());
        assertArrayEquals(OK, response.await());
    }

    @Test
    @DisplayName("watch checks the condition immediately: an already-durable batch completes at registration")
    void watchCompletesImmediatelyWhenAlreadySatisfied() {
        DelayedOperations operations = new DelayedOperations();
        DelayedResponse response = new DelayedResponse(5000, () -> true, () -> OK, () -> TIMEOUT);

        operations.watch(new PartitionLogs.Key("demo", 0), response);
        assertTrue(response.isDone());
        assertArrayEquals(OK, response.await());
    }

    @Test
    @DisplayName("maybeComplete without watchers, and after completion, is a harmless no-op")
    void maybeCompleteWithoutWatchersIsANoop() {
        DelayedOperations operations = new DelayedOperations();
        PartitionLogs.Key key = new PartitionLogs.Key("demo", 0);
        operations.maybeComplete(key);

        DelayedResponse response = new DelayedResponse(5000, () -> true, () -> OK, () -> TIMEOUT);
        operations.watch(key, response);
        operations.maybeComplete(key);
        operations.maybeComplete(key);
        assertArrayEquals(OK, response.await());
    }
}
