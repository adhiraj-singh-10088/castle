package com.castle;

import com.castle.broker.BrokerState;
import com.castle.config.ClusterConfig;
import com.castle.network.Server;
import com.castle.replica.ReplicaFetcher;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * The multi-broker process model: start a whole cluster from one config file with one
 * command.
 *
 * <pre>
 *   java -cp target/classes com.castle.Cluster [cluster.properties]
 * </pre>
 *
 * <p>Each broker in the file gets what a broker process would have — its own
 * {@link BrokerState}, its own port, its own log directory
 * ({@code <log.dirs>/broker-<id>}), its own accept loop thread, and a
 * {@link ReplicaFetcher} thread when it follows partitions. The brokers share nothing
 * except the static config: leader and replica assignment comes from the file (no
 * controller, no leader election — PLAN.md's Week 7 scope decision), and every broker
 * answers Metadata from the same file, so all of them report the same brokers, leaders
 * and replicas. Records move between them over the wire: a follower fetches from its
 * leader's port with the same Fetch API a consumer uses.
 */
public final class Cluster implements AutoCloseable {

    private record BrokerRuntime(BrokerState state, Server server, Thread serverThread, ReplicaFetcher fetcher) {
    }

    private final List<BrokerRuntime> brokers;
    private final AtomicBoolean closed = new AtomicBoolean();

    private Cluster(List<BrokerRuntime> brokers) {
        this.brokers = brokers;
    }

    /** Starts every broker in the file at {@code path}. */
    public static Cluster start(Path configFile) throws IOException {
        return start(ClusterConfig.fromFile(configFile));
    }

    /**
     * Starts every broker in {@code config}: binds each broker's port and waits until
     * it accepts connections, then starts the replica fetchers (leaders must be
     * listening before followers ask them for data).
     */
    public static Cluster start(ClusterConfig config) throws IOException {
        List<BrokerRuntime> started = new ArrayList<>();
        try {
            for (ClusterConfig.Broker broker : config.brokers()) {
                BrokerState state = config.brokerState(broker.id());
                Server server = new Server(state);
                Thread serverThread = Thread.ofPlatform()
                        .name("broker-" + broker.id() + "-server")
                        .start(() -> {
                            try {
                                server.run();
                            } catch (IOException stopped) {
                                System.out.printf("broker %d: server stopped — %s%n", broker.id(),
                                        stopped.getMessage());
                            }
                        });
                BrokerRuntime runtime = new BrokerRuntime(state, server, serverThread, new ReplicaFetcher(state));
                started.add(runtime);
                awaitPort(broker.host(), broker.port());
            }
            for (BrokerRuntime runtime : started) {
                runtime.fetcher().start();
            }
            return new Cluster(started);
        } catch (IOException | RuntimeException failure) {
            for (BrokerRuntime runtime : started) {
                runtime.fetcher().close();
                try {
                    runtime.server().close();
                    runtime.state().close();
                } catch (IOException suppressed) {
                    failure.addSuppressed(suppressed);
                }
            }
            throw failure;
        }
    }

    /** Waits until the broker's port accepts a connection — the "listening" signal. */
    private static void awaitPort(String host, int port) throws IOException {
        for (int attempt = 0; attempt < 250; attempt++) {
            try (Socket probe = new Socket()) {
                probe.connect(new InetSocketAddress(host, port), 100);
                return;
            } catch (IOException notYet) {
                try {
                    Thread.sleep(20);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IOException("interrupted waiting for " + host + ":" + port, interrupted);
                }
            }
        }
        throw new IOException("broker port " + host + ":" + port + " never started accepting");
    }

    public static void main(String[] args) throws IOException {
        Path config = args.length > 0 ? Path.of(args[0]) : Path.of("cluster.properties");
        try (Cluster cluster = start(config)) {
            System.out.println("castle cluster up: " + cluster.bootstrap() + " (ctrl-c to stop)");
            Runtime.getRuntime().addShutdownHook(new Thread(cluster::close, "cluster-shutdown"));
            CountDownLatch forever = new CountDownLatch(1);
            try {
                forever.await();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /** {@code host:port} for every broker, in id order — a client's bootstrap.servers string. */
    public String bootstrap() {
        StringBuilder out = new StringBuilder();
        for (BrokerRuntime runtime : brokers) {
            if (out.length() > 0) {
                out.append(',');
            }
            out.append(runtime.state().host()).append(':').append(runtime.state().port());
        }
        return out.toString();
    }

    /** One broker's state, for assertions in tests (null when no such broker). */
    public BrokerState state(int brokerId) {
        for (BrokerRuntime runtime : brokers) {
            if (runtime.state().nodeId() == brokerId) {
                return runtime.state();
            }
        }
        return null;
    }

    /** One broker's listening port. */
    public int port(int brokerId) {
        BrokerState state = state(brokerId);
        if (state == null) {
            throw new IllegalArgumentException("no broker " + brokerId + " in this cluster");
        }
        return state.port();
    }

    /**
     * Graceful shutdown: stop the fetchers, stop accepting, drain in-flight requests,
     * then close the logs. Idempotent — the shutdown hook and the try-with-resources
     * may both call it.
     */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        for (BrokerRuntime runtime : brokers) {
            runtime.fetcher().close();
        }
        for (BrokerRuntime runtime : brokers) {
            try {
                runtime.server().close();
            } catch (IOException failure) {
                System.out.println("shutdown: " + failure.getMessage());
            }
        }
        for (BrokerRuntime runtime : brokers) {
            try {
                runtime.serverThread().join(2000);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }
        for (BrokerRuntime runtime : brokers) {
            try {
                runtime.state().close();
            } catch (IOException failure) {
                System.out.println("shutdown: " + failure.getMessage());
            }
        }
    }
}
