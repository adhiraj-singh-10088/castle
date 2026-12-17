package com.castle.broker;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory topic metadata: a name and a partition count per topic.
 *
 * <p>Partitions are numbered {@code 0..partitions-1} and all of them are led by this broker —
 * there is no controller and no replica assignment yet (PLAN.md: static assignment, later).
 */
public final class TopicCatalog {

    /** One topic's metadata. */
    public record Topic(String name, int partitions) {
    }

    private final Map<String, Topic> topics = new ConcurrentHashMap<>();
    private final int defaultPartitions;

    public TopicCatalog(int defaultPartitions) {
        this.defaultPartitions = defaultPartitions;
    }

    /** Partition count for topics created without one (Metadata auto-create, CreateTopics -1). */
    public int defaultPartitions() {
        return defaultPartitions;
    }

    public Topic get(String name) {
        return topics.get(name);
    }

    /** Metadata auto-create: returns the existing topic, or creates it with the default count. */
    public Topic getOrCreate(String name) {
        return topics.computeIfAbsent(name, n -> new Topic(n, defaultPartitions));
    }

    /** @return true when the topic was stored, false when the name was already taken */
    public boolean create(String name, int partitions) {
        return topics.putIfAbsent(name, new Topic(name, partitions)) == null;
    }

    /** Snapshot sorted by name, so responses are deterministic. */
    public List<Topic> all() {
        List<Topic> all = new ArrayList<>(topics.values());
        all.sort(Comparator.comparing(Topic::name));
        return all;
    }
}
