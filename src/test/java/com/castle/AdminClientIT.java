package com.castle;

import com.castle.harness.InProcessCastle;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Properties;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * Checkpoint 1, as a test: the unmodified official AdminClient, pointed at castle, creates a
 * topic through CreateTopics and sees it back through Metadata (listTopics).
 *
 * <p>The broker comes from {@link InProcessCastle} — the same in-process pattern, factored
 * out so every IT shares the start/wait/shutdown logic. Run with: {@code mvn verify}.
 */
class AdminClientIT {

    private InProcessCastle castle;
    private AdminClient admin;

    @BeforeEach
    void startBroker() throws Exception {
        castle = InProcessCastle.start();

        Properties props = new Properties();
        props.put("bootstrap.servers", castle.bootstrap());
        props.put("request.timeout.ms", "5000");
        props.put("default.api.timeout.ms", "10000");
        admin = AdminClient.create(props);
    }

    @AfterEach
    void stopBroker() throws Exception {
        if (admin != null) {
            admin.close();
        }
        if (castle != null) {
            castle.close();
        }
    }

    @Test
    @DisplayName("createTopics then listTopics round-trips through the official client")
    void createsAndListsTopics() throws Exception {
        admin.createTopics(List.of(new NewTopic("demo", 3, (short) 1))).all().get();
        Set<String> names = admin.listTopics().names().get();
        assertEquals(Set.of("demo"), names);
    }

    @Test
    @DisplayName("describeCluster falls back to Metadata when DescribeCluster is not advertised")
    void describeClusterFallsBackToMetadata() throws Exception {
        assertNotNull(admin.describeCluster().clusterId().get());
        assertEquals(1, admin.describeCluster().nodes().get().size());
    }
}
