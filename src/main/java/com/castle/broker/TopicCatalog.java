package com.castle.broker;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Topic metadata: a name and a partition count per topic.
 *
 * <p>Partitions are numbered {@code 0..partitions-1} and all of them are led by this broker —
 * there is no controller and no replica assignment yet (PLAN.md: static assignment, later).
 *
 * <p>The catalog lives in memory but is **rebuilt from the partition directories at
 * startup** ({@link #rebuild(Path, int)}): Kafka keeps topic metadata in its metadata
 * log, castle keeps it in the {@code <topic>-<partition>/} directory names it already
 * writes. A topic whose partitions were written to before a restart comes back with
 * partition count = highest partition index + 1; a topic that never created a partition
 * directory is not on disk and stays absent until it is created again.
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

    /**
     * Rebuilds the catalog from the partition directories under {@code logDir}
     * ({@code <topic>-<partition>/}, the layout {@code PartitionLogs} creates).
     *
     * <p>The partition count is the highest partition index seen + 1, not the number of
     * directories — a 3-partition topic where only partition 2 has a directory still
     * comes back as 3 partitions. Names that do not end in a non-negative integer are
     * not partition directories and are skipped. Topics whose name starts with
     * {@code __} (the internal {@code __consumer_offsets} log) are not user topics and
     * are left out of the catalog. A missing log directory is an empty catalog.
     */
    public static TopicCatalog rebuild(Path logDir, int defaultPartitions) throws IOException {
        TopicCatalog catalog = new TopicCatalog(defaultPartitions);
        if (!Files.isDirectory(logDir)) {
            return catalog;
        }
        Map<String, Integer> highestPartition = new HashMap<>();
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(logDir)) {
            for (Path entry : entries) {
                if (!Files.isDirectory(entry)) {
                    continue;
                }
                String name = entry.getFileName().toString();
                int dash = name.lastIndexOf('-');
                if (dash <= 0 || dash == name.length() - 1) {
                    continue;
                }
                int partition;
                try {
                    partition = Integer.parseInt(name.substring(dash + 1));
                } catch (NumberFormatException notAPartitionDirectory) {
                    continue;
                }
                if (partition < 0) {
                    continue;
                }
                String topic = name.substring(0, dash);
                if (topic.startsWith("__")) {
                    continue;
                }
                highestPartition.merge(topic, partition, Math::max);
            }
        }
        for (Map.Entry<String, Integer> topic : highestPartition.entrySet()) {
            catalog.create(topic.getKey(), topic.getValue() + 1);
        }
        return catalog;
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
