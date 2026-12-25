package com.castle.harness;

import com.castle.broker.BrokerState;
import com.castle.network.Server;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.stream.Stream;

/**
 * The integration harness: castle running in-process on an ephemeral port, with its
 * partition logs in a throwaway directory, so an IT can point an official client (or
 * a raw socket) at it without touching 9092 or the repo's data directory.
 *
 * <p>{@link #start()} picks a free port, starts the server's accept loop on a virtual
 * thread, and waits until the port accepts. {@link #close()} exercises the server's
 * real graceful shutdown path — stop accepting, drain, close the logs — and removes
 * the temporary log directory. The AdminClientIT that first used this pattern inline
 * became the harness; every IT class in this project shares it.
 */
public final class InProcessCastle implements AutoCloseable {

    private final BrokerState state;
    private final Server server;
    private final Thread serverThread;
    private final int port;
    private final Path logDir;

    public static InProcessCastle start() throws Exception {
        int port;
        try (ServerSocket probe = new ServerSocket(0)) {
            port = probe.getLocalPort();
        }
        Path logDir = Files.createTempDirectory("castle-it-");
        BrokerState state = BrokerState.singleBroker("127.0.0.1", port, logDir);
        Server server = new Server(state);
        Thread serverThread = Thread.ofVirtual().start(() -> {
            try {
                server.run();
            } catch (IOException ignored) {
                // accept() throws when close() shuts the listener down: normal path
            }
        });
        for (int attempt = 0; attempt < 250; attempt++) {
            if (portAccepts(port)) {
                break;
            }
            Thread.sleep(20);
        }
        return new InProcessCastle(state, server, serverThread, port, logDir);
    }

    /** True once the server's listener answers a connect — the "start finished" signal. */
    private static boolean portAccepts(int port) {
        try (Socket probe = new Socket()) {
            probe.connect(new InetSocketAddress("127.0.0.1", port), 100);
            return true;
        } catch (IOException notYet) {
            return false;
        }
    }

    private InProcessCastle(BrokerState state, Server server, Thread serverThread, int port, Path logDir) {
        this.state = state;
        this.server = server;
        this.serverThread = serverThread;
        this.port = port;
        this.logDir = logDir;
    }

    /** The bootstrap string an official client takes: {@code host:port}. */
    public String bootstrap() {
        return "127.0.0.1:" + port;
    }

    public int port() {
        return port;
    }

    /** Where this broker's partition logs live — {@code <logDir>/<topic>-<partition>/}. */
    public Path logDir() {
        return logDir;
    }

    /** The broker state itself, for assertions that look at in-memory state. */
    public BrokerState state() {
        return state;
    }

    @Override
    public void close() throws IOException {
        server.close();
        try {
            serverThread.join(2000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt(); // keep the flag; never swallow it
        }
        state.close();
        deleteRecursively(logDir);
    }

    private static void deleteRecursively(Path dir) throws IOException {
        if (!Files.exists(dir)) {
            return;
        }
        try (Stream<Path> paths = Files.walk(dir)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(path);
            }
        }
    }
}
