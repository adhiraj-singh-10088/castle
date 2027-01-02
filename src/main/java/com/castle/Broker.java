package com.castle;

import com.castle.broker.BrokerState;
import com.castle.config.BrokerConfig;
import com.castle.network.Server;
import com.castle.replica.ReplicaFetcher;
import com.castle.storage.LogSegment;
import com.castle.storage.PartitionLog;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Entry point. Loads server.properties (or the file named on the command line),
 * starts the server, gets out of the way.
 *
 * <p>System properties still win for the bind address: {@code -Dcastle.port=0}
 * is how tests start the broker on an ephemeral port without touching any file.
 */
public final class Broker {

    private static final String VERSION = "0.1.0";
    private static final String DEFAULT_CONFIG = "server.properties";

    private Broker() {
    }

    public static void main(String[] args) throws IOException {
        BrokerConfig config = load(args.length > 0 ? Path.of(args[0]) : Path.of(DEFAULT_CONFIG));

        System.out.printf("castle %s — listening on %s:%d%n", VERSION, config.host(), config.port());
        // The startup banner ui-context.md asks for: where the logs go and how they are
        // made durable — the fsync policy is a configured promise, so it is stated, not assumed.
        System.out.printf("log.dirs=%s log.segment.bytes=%d fsync=every batch (interval %d)%n",
                config.logDir(), PartitionLog.DEFAULT_MAX_SEGMENT_BYTES, LogSegment.FLUSH_EVERY_BATCH);
        System.out.println("waiting for connections (ctrl-c to stop)");

        BrokerState state = config.brokerState();
        Server server = new Server(state);
        ReplicaFetcher fetcher = new ReplicaFetcher(state);   // no-op unless this broker follows partitions
        // SIGTERM / Ctrl-C path: the JVM runs shutdown hooks on SIGINT and SIGTERM, so the
        // hook is where the graceful shutdown starts — stop the fetcher, stop accepting,
        // drain in-flight requests (bounded by Server.DRAIN_TIMEOUT_MS), close the
        // partition logs, then let the JVM exit.
        Runtime.getRuntime().addShutdownHook(Thread.ofVirtual().unstarted(() -> {
            fetcher.close();
            try {
                server.close();
                state.close();
            } catch (IOException e) {
                System.out.println("shutdown: " + e.getMessage());
            }
        }));
        fetcher.start();
        server.run();
    }

    static BrokerConfig load(Path path) throws IOException {
        if (Files.exists(path)) {
            return BrokerConfig.fromFile(path);
        }
        System.out.printf("no %s found — using defaults (system properties still apply)%n", path);
        return BrokerConfig.parse(new ByteArrayInputStream(new byte[0]));
    }
}
