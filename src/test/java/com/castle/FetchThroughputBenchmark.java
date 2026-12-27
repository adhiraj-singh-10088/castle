package com.castle;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * The zero-copy fetch row's "measurable throughput gain": sends the same file over a
 * loopback socket twice — once via {@link FileChannel#transferTo} (the production
 * fetch path: {@code sendfile(2)} on Linux) and once by copying through a heap
 * ByteBuffer (what a naive read-then-write response does) — and prints MB/s.
 *
 * <p>Not a JUnit test on purpose (the name does not match surefire's *Test pattern; a
 * throughput number on a laptop is evidence for the digest and README, not a CI gate).
 * Run manually after {@code mvn -q test-compile}:
 *
 * <pre>
 *   java -cp target/test-classes:target/classes com.castle.FetchThroughputBenchmark
 * </pre>
 */
public final class FetchThroughputBenchmark {

    private static final int FILE_BYTES = 128 * 1024 * 1024;
    private static final int CHUNK_BYTES = 64 * 1024;
    private static final int RUNS = 3;

    private FetchThroughputBenchmark() {
    }

    public static void main(String[] args) throws Exception {
        Path file = Files.createTempFile("castle-zero-copy-bench-", ".log");
        try {
            writeFile(file);
            System.out.printf("file: %d MB, loopback, %d runs each%n", FILE_BYTES / (1024 * 1024), RUNS);
            // Warm up both paths once, then measure alternately so JIT/CPU drift hits both.
            transferRun(file);
            copyRun(file);
            double[] transfer = new double[RUNS];
            double[] copy = new double[RUNS];
            for (int i = 0; i < RUNS; i++) {
                transfer[i] = transferRun(file);
                copy[i] = copyRun(file);
            }
            double transferAvg = average(transfer);
            double copyAvg = average(copy);
            System.out.printf("transferTo (sendfile): %.1f MB/s  runs: %s%n", transferAvg, format(transfer));
            System.out.printf("heap copy (read+write): %.1f MB/s  runs: %s%n", copyAvg, format(copy));
            System.out.printf("speedup: %.2fx%n", transferAvg / copyAvg);
        } finally {
            Files.deleteIfExists(file);
        }
    }

    private static void writeFile(Path file) throws IOException {
        byte[] chunk = new byte[CHUNK_BYTES];
        for (int i = 0; i < chunk.length; i++) {
            chunk[i] = (byte) i;
        }
        try (FileChannel out = FileChannel.open(file,
                StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            int written = 0;
            while (written < FILE_BYTES) {
                written += out.write(ByteBuffer.wrap(chunk));
            }
        }
    }

    private static double transferRun(Path file) throws Exception {
        return runServer(file, true);
    }

    private static double copyRun(Path file) throws Exception {
        return runServer(file, false);
    }

    private static double runServer(Path file, boolean zeroCopy) throws Exception {
        try (ServerSocketChannel listener = ServerSocketChannel.open()) {
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            int port = ((InetSocketAddress) listener.getLocalAddress()).getPort();
            Thread server = Thread.ofVirtual().start(() -> {
                try (SocketChannel socket = listener.accept()) {
                    if (zeroCopy) {
                        serverTransfer(file, socket);
                    } else {
                        serverCopy(file, socket);
                    }
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });
            long start = System.nanoTime();
            try (SocketChannel client = SocketChannel.open()) {
                client.setOption(StandardSocketOptions.TCP_NODELAY, true);
                client.connect(new InetSocketAddress("127.0.0.1", port));
                ByteBuffer sink = ByteBuffer.allocate(CHUNK_BYTES);
                long read = 0;
                while (read < FILE_BYTES) {
                    sink.clear();
                    int n = client.read(sink);
                    if (n < 0) {
                        throw new IOException("server closed early at " + read);
                    }
                    read += n;
                }
            }
            server.join();
            double seconds = (System.nanoTime() - start) / 1_000_000_000.0;
            return (FILE_BYTES / (1024.0 * 1024.0)) / seconds;
        }
    }

    private static void serverTransfer(Path file, SocketChannel socket) throws IOException {
        try (FileChannel source = FileChannel.open(file, StandardOpenOption.READ)) {
            long position = 0;
            long remaining = FILE_BYTES;
            while (remaining > 0) {
                long n = source.transferTo(position, remaining, socket);
                if (n <= 0) {
                    throw new IOException("transferTo stalled at " + position);
                }
                position += n;
                remaining -= n;
            }
        }
    }

    private static void serverCopy(Path file, SocketChannel socket) throws IOException {
        try (FileChannel source = FileChannel.open(file, StandardOpenOption.READ)) {
            ByteBuffer buffer = ByteBuffer.allocate(CHUNK_BYTES);
            long position = 0;
            while (position < FILE_BYTES) {
                buffer.clear();
                int n = source.read(buffer, position);
                if (n < 0) {
                    throw new IOException("file ended early");
                }
                position += n;
                buffer.flip();
                while (buffer.hasRemaining()) {
                    socket.write(buffer);
                }
            }
        }
    }

    private static double average(double[] values) {
        double sum = 0;
        for (double value : values) {
            sum += value;
        }
        return sum / values.length;
    }

    private static String format(double[] values) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < values.length; i++) {
            if (i > 0) {
                sb.append(", ");
            }
            sb.append(String.format("%.1f", values[i]));
        }
        return sb.append("]").toString();
    }
}
