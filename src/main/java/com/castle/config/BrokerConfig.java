package com.castle.config;

import com.castle.broker.BrokerState;
import com.castle.broker.TopicCatalog;
import com.castle.storage.PartitionLogs;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

/**
 * castle's server.properties — Kafka-style {@code key=value} config, hand-parsed.
 *
 * <p>Kafka's config file is a flat map of {@code key=value} lines; {@code #} and
 * {@code !} start comments, blank lines are skipped, and the value runs to the end
 * of the line (a {@code listeners=PLAINTEXT://...} value contains the {@code =}).
 * Hand-rolling this instead of reusing {@link Properties} keeps exactly those
 * semantics visible — and keeps Java's backslash-escape behaviour out of the picture.
 *
 * <p>Recognised keys (Kafka-style names where Kafka has one):
 * <pre>
 *   castle.host      bind host, default 127.0.0.1
 *   castle.port      bind port, default 9092 — the port Kafka clients default to
 *   broker.id        node id for Metadata, default 1
 *   cluster.id       cluster id returned by Metadata, default castle-local-0001
 *   num.partitions   partitions for auto-created topics, default 1
 *   log.dirs         log directory for partition segments, default data
 * </pre>
 *
 * <p>{@code log.dirs} is Kafka's key name for one directory of partition logs
 * ({@code <log.dirs>/<topic>-<partition>/}); a comma-separated multi-directory list is
 * not supported — this broker has one log directory.
 *
 * <p>Precedence: {@code castle.host} / {@code castle.port} <b>system properties</b>
 * override the file (tests start the broker with an ephemeral port that way), the
 * file overrides the built-in defaults, and unknown keys are reported and ignored —
 * a typo must not silently look like a working config.
 */
public record BrokerConfig(String host, int port, int brokerId, String clusterId, int numPartitions,
        Path logDir) {

    public static final String DEFAULT_HOST = "127.0.0.1";
    public static final int DEFAULT_PORT = 9092;

    private static final Map<String, String> DEFAULTS = Map.of(
            "castle.host", DEFAULT_HOST,
            "castle.port", Integer.toString(DEFAULT_PORT),
            "broker.id", "1",
            "cluster.id", "castle-local-0001",
            "num.partitions", "1",
            "log.dirs", "data");

    /** Reads a properties file; throws on I/O failure so the caller sees a broken file. */
    public static BrokerConfig fromFile(Path path) throws IOException {
        try (InputStream in = Files.newInputStream(path)) {
            return parse(in);
        }
    }

    /** Parses properties from a stream (also the test seam). */
    public static BrokerConfig parse(InputStream in) throws IOException {
        return fromMap(readProperties(in));
    }

    private static Map<String, String> readProperties(InputStream in) throws IOException {
        Map<String, String> values = new HashMap<>(DEFAULTS);
        String raw = new String(in.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
        int lineNumber = 0;
        for (String line : raw.split("\n", -1)) {
            lineNumber++;
            String trimmed = line.strip();
            if (trimmed.isEmpty() || trimmed.startsWith("#") || trimmed.startsWith("!")) {
                continue;
            }
            int eq = trimmed.indexOf('=');
            if (eq <= 0) {
                throw new IOException(pathlessMessage(lineNumber, line, "expected key=value"));
            }
            String key = trimmed.substring(0, eq).strip();
            String value = trimmed.substring(eq + 1).strip();
            if (!DEFAULTS.containsKey(key)) {
                System.out.printf("config: ignoring unknown key '%s'%n", key);
                continue;
            }
            values.put(key, value);
        }
        return values;
    }

    private static String pathlessMessage(int lineNumber, String line, String problem) {
        return "config line " + lineNumber + ": " + problem + " — \"" + line.strip() + "\"";
    }

    static BrokerConfig fromMap(Map<String, String> values) {
        String host = System.getProperty("castle.host", values.get("castle.host"));
        int port = Integer.getInteger("castle.port", Integer.parseInt(values.get("castle.port")));
        return new BrokerConfig(
                host,
                port,
                Integer.parseInt(values.get("broker.id")),
                values.get("cluster.id"),
                Integer.parseInt(values.get("num.partitions")),
                Path.of(values.get("log.dirs")));
    }

    /** The broker state this config describes: node 1 is also the controller, single broker. */
    public BrokerState brokerState() throws IOException {
        return new BrokerState(brokerId, host, port, clusterId,
                TopicCatalog.rebuild(logDir, numPartitions), new PartitionLogs(logDir));
    }
}
