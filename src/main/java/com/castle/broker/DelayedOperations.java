package com.castle.broker;

import com.castle.storage.PartitionLogs;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The watch list for delayed responses: operations waiting on one partition's
 * durability, re-tried whenever a batch lands on that partition.
 *
 * <p>Kafka pairs its watch map with a purger thread that expires operations at their
 * deadline. Castle's connection runs on its own virtual thread and waits on the
 * response with a bounded {@code get(remaining)} — the waiter is its own timer, so
 * there is nothing for a purger to do. What remains is the part that matters: an
 * operation is checked once at registration and re-checked on every append to the
 * partition it watches.
 *
 * <p><b>Why the lock.</b> The append path writes the durable offset (volatile) and
 * then calls {@link #maybeComplete}; registration adds the operation and then calls
 * {@code tryComplete()}. Both take this lock, which orders the two checks: an append
 * that finished before registration is seen by the registration check, and one that
 * lands after registration is seen by {@code maybeComplete}. Without the shared lock
 * a wakeup could be lost between the two.
 */
public final class DelayedOperations {

    private final Object lock = new Object();
    private final Map<PartitionLogs.Key, Set<DelayedResponse>> watchers = new HashMap<>();

    /** Watch one partition for a delayed response: checks the condition immediately, then on appends. */
    public void watch(PartitionLogs.Key key, DelayedResponse response) {
        synchronized (lock) {
            watchers.computeIfAbsent(key, k -> new HashSet<>()).add(response);
        }
        if (response.tryComplete()) {
            unwatch(key, response);
        }
    }

    /** The append-path hook: the partition's durable offset moved — re-check its watchers. */
    public void maybeComplete(PartitionLogs.Key key) {
        List<DelayedResponse> candidates;
        synchronized (lock) {
            Set<DelayedResponse> watching = watchers.get(key);
            if (watching == null) {
                return;
            }
            candidates = new ArrayList<>(watching);
        }
        for (DelayedResponse response : candidates) {
            if (response.tryComplete()) {
                unwatch(key, response);
            }
        }
    }

    private void unwatch(PartitionLogs.Key key, DelayedResponse response) {
        synchronized (lock) {
            Set<DelayedResponse> watching = watchers.get(key);
            if (watching != null) {
                watching.remove(response);
                if (watching.isEmpty()) {
                    watchers.remove(key);
                }
            }
        }
    }
}
