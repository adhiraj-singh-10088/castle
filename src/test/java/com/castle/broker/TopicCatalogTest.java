package com.castle.broker;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Topic metadata rebuilt from the partition directories at startup: the log directory is
 * the only durable record of which topics exist, and its {@code <topic>-<partition>/}
 * names are enough to restore a name and a partition count — the harden row's answer to
 * "topic metadata did not survive a restart".
 *
 * <p>Run with: {@code mvn -q -Dtest=TopicCatalogTest test}
 */
class TopicCatalogTest {

    @TempDir
    Path tmp;

    private void dir(String name) throws IOException {
        Files.createDirectories(tmp.resolve(name));
    }

    @Test
    @DisplayName("rebuild reads <topic>-<partition> dirs: count is the highest partition index + 1")
    void rebuildReadsTopicNamesAndHighestPartition() throws IOException {
        dir("orders-0");
        dir("orders-2");                       // only partitions 0 and 2 have directories
        dir("castle-fetch-demo-0");
        dir("castle-fetch-demo-1");
        dir("topic-with-hyphens-1");
        dir("single-0");
        TopicCatalog catalog = TopicCatalog.rebuild(tmp, 1);

        assertEquals(3, catalog.get("orders").partitions(), "highest partition 2 → 3 partitions, not 2");
        assertEquals(2, catalog.get("castle-fetch-demo").partitions());
        assertEquals(2, catalog.get("topic-with-hyphens").partitions(), "the last dash splits topic from partition");
        assertEquals(1, catalog.get("single").partitions());
        assertEquals(4, catalog.all().size());
        assertEquals(1, catalog.defaultPartitions(), "the auto-create default is passed through");
    }

    @Test
    @DisplayName("rebuild skips non-partition names, files and internal __ topics")
    void rebuildSkipsWhatIsNotAUserTopicPartition() throws IOException {
        dir("valid-0");
        dir("not-a-partition");
        dir("x-y-abc");
        dir("trailing-dash-");
        Files.writeString(tmp.resolve("a-file-0"), "not a directory");
        dir("__consumer_offsets-0");
        dir("__transaction_state-3");

        TopicCatalog catalog = TopicCatalog.rebuild(tmp, 2);
        List<String> names = catalog.all().stream().map(TopicCatalog.Topic::name).toList();
        assertEquals(List.of("valid"), names);
        assertNull(catalog.get("__consumer_offsets"), "the offsets log is internal, not a catalog topic");
        assertNull(catalog.get("not-a-partition"));
        assertEquals(2, catalog.defaultPartitions());
    }

    @Test
    @DisplayName("rebuild of a missing log directory is an empty catalog")
    void missingLogDirIsEmpty() throws IOException {
        TopicCatalog catalog = TopicCatalog.rebuild(tmp.resolve("does-not-exist"), 1);
        assertTrue(catalog.all().isEmpty());
    }

    @Test
    @DisplayName("a BrokerState reopened over the same log dir finds its topics again")
    void brokerStateRestartRestoresTopics() throws Exception {
        try (BrokerState state = BrokerState.singleBroker("127.0.0.1", 9092, tmp)) {
            assertTrue(state.topics().create("orders", 3));
            state.logs().getOrCreate("orders", 0);
            state.logs().getOrCreate("orders", 2);
        }
        try (BrokerState reopened = BrokerState.singleBroker("127.0.0.1", 9092, tmp)) {
            assertNotNull(reopened.topics().get("orders"), "topic metadata came back from the directory names");
            assertEquals(3, reopened.topics().get("orders").partitions());
            assertNull(reopened.topics().get("__consumer_offsets"));
        }
    }
}
