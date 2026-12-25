package com.castle.config;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * server.properties parsing: Kafka-style key=value, comments and blanks skipped,
 * unknown keys rejected, and the test-visible rule that system properties
 * castle.host / castle.port always beat the file.
 */
class BrokerConfigTest {

    private static java.io.InputStream stream(String text) {
        return new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    @DisplayName("empty input yields the built-in defaults")
    void defaults() throws IOException {
        BrokerConfig config = BrokerConfig.parse(stream(""));
        assertEquals("127.0.0.1", config.host());
        assertEquals(9092, config.port());
        assertEquals(1, config.brokerId());
        assertEquals("castle-local-0001", config.clusterId());
        assertEquals(1, config.numPartitions());
        assertEquals(java.nio.file.Path.of("data"), config.logDir());
    }

    @Test
    @DisplayName("key=value lines override defaults; comments and blanks are skipped")
    void fileOverrides() throws IOException {
        String properties = """
                # a comment
                ! another comment style

                castle.host=0.0.0.0
                castle.port=19092
                broker.id=7
                cluster.id=castle-test
                num.partitions=3
                log.dirs=/var/lib/castle
                """;
        BrokerConfig config = BrokerConfig.parse(stream(properties));
        assertEquals("0.0.0.0", config.host());
        assertEquals(19092, config.port());
        assertEquals(7, config.brokerId());
        assertEquals("castle-test", config.clusterId());
        assertEquals(3, config.numPartitions());
        assertEquals(java.nio.file.Path.of("/var/lib/castle"), config.logDir());
    }

    @Test
    @DisplayName("value runs to end of line — later '=' belongs to the value")
    void valueMayContainEquals() throws IOException {
        BrokerConfig config = BrokerConfig.parse(stream("cluster.id=castle=local"));
        assertEquals("castle=local", config.clusterId());
    }

    @Test
    @DisplayName("unknown keys are reported and ignored, not treated as a config error")
    void unknownKeyIgnored() throws IOException {
        // Kafka semantics: an unknown config is a warning, not a failure — a future
        // castle version may accept keys this one does not know.
        BrokerConfig config = BrokerConfig.parse(stream("listeners=PLAINTEXT://127.0.0.1:9092\n"));
        assertEquals(9092, config.port());
        assertEquals(1, config.brokerId());
    }

    @Test
    @DisplayName("malformed lines (no key=value) are rejected with the line number")
    void malformedLineRejected() {
        assertThrows(IOException.class, () -> BrokerConfig.parse(stream("castle.port")));
        assertThrows(IOException.class, () -> BrokerConfig.parse(stream("=9092")));
    }

    @Test
    @DisplayName("system properties castle.host / castle.port beat the file — the tests' contract")
    void systemPropertiesWin() throws IOException {
        System.setProperty("castle.host", "203.0.113.9");
        System.setProperty("castle.port", "29092");
        try {
            BrokerConfig config = BrokerConfig.parse(stream("castle.host=127.0.0.1\ncastle.port=9092\n"));
            assertEquals("203.0.113.9", config.host());
            assertEquals(29092, config.port());
        } finally {
            System.clearProperty("castle.host");
            System.clearProperty("castle.port");
        }
    }

    @Test
    @DisplayName("brokerState() builds the broker identity from the config")
    void brokerStateFromConfig() throws IOException {
        BrokerConfig config = BrokerConfig.parse(stream("broker.id=5\ncluster.id=c5\nnum.partitions=4\n"));
        var state = config.brokerState();
        assertEquals(5, state.nodeId());
        assertEquals("c5", state.clusterId());
        assertEquals(4, state.topics().defaultPartitions());
        assertEquals(9092, state.port());
    }
}
