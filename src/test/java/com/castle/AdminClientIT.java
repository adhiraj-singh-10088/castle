package com.castle;

import com.castle.broker.BrokerState;
import com.castle.network.Server;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.Properties;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * Checkpoint 1, as a test: the unmodified official AdminClient, pointed at castle, creates a
 * topic through CreateTopics and sees it back through Metadata (listTopics).
 *
 * <p>Run with: {@code mvn -q -Dtest=AdminClientIT verify} — or just {@code mvn verify}.
 */
class AdminClientIT {

    private Server server;
    private Thread serverThread;
    private AdminClient admin;

    @BeforeEach
    void startBroker() throws Exception {
        int port;
        try (ServerSocket probe = new ServerSocket(0)) {
            port = probe.getLocalPort();
        }
        server = new Server(BrokerState.singleBroker("127.0.0.1", port));
        serverThread = Thread.ofVirtual().start(() -> {
            try {
                server.run();
            } catch (IOException ignored) {
                // accept() throws when the test closes the server socket
            }
        });

        for (int attempt = 0; attempt < 100; attempt++) {
            try (Socket probe = new Socket("127.0.0.1", port)) {
                break;
            } catch (IOException notYet) {
                Thread.sleep(20);
            }
        }

        Properties props = new Properties();
        props.put("bootstrap.servers", "127.0.0.1:" + port);
        props.put("request.timeout.ms", "5000");
        props.put("default.api.timeout.ms", "10000");
        admin = AdminClient.create(props);
    }

    @AfterEach
    void stopBroker() throws Exception {
        if (admin != null) {
            admin.close();
        }
        if (server != null) {
            server.close();
        }
        if (serverThread != null) {
            serverThread.join(2000);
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
